terraform {
  required_version = ">= 1.10.0"

  backend "s3" {
    bucket       = "cdebite-tfstate-880425593325-eu-central-1"
    key          = "platform/warehouse/terraform.tfstate"
    region       = "eu-central-1"
    encrypt      = true
    use_lockfile = true
  }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.84"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = merge(var.tags, {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "Terraform"
    })
  }
}

data "aws_caller_identity" "current" {}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

data "terraform_remote_state" "storage" {
  backend = "s3"

  config = {
    bucket = "cdebite-tfstate-880425593325-eu-central-1"
    key    = "platform/storage/terraform.tfstate"
    region = var.aws_region
  }
}

locals {
  namespace_name = "${var.project_name}-${var.environment}"
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "Terraform"
  }
  raw_bucket_name = data.terraform_remote_state.storage.outputs.raw_bucket_name
  raw_bucket_arn  = data.terraform_remote_state.storage.outputs.raw_bucket_arn
}

resource "aws_cloudwatch_log_group" "redshift_connection" {
  name              = "/aws/redshift/${local.namespace_name}/connectionlog"
  retention_in_days = 30
  tags              = merge(local.common_tags, { Purpose = "Redshift connection audit logs" })
}

resource "aws_cloudwatch_log_group" "redshift_user" {
  name              = "/aws/redshift/${local.namespace_name}/userlog"
  retention_in_days = 30
  tags              = merge(local.common_tags, { Purpose = "Redshift user logs" })
}

resource "aws_security_group" "dbt_runner" {
  name        = "${var.project_name}-dbt-runner"
  description = "Outbound-only security group for the on-demand dbt Fargate task."
  vpc_id      = data.aws_vpc.default.id
  egress      = []
  lifecycle {
    ignore_changes = [egress]
  }
  tags = merge(local.common_tags, { Purpose = "On-demand dbt runner" })
}

resource "aws_security_group" "redshift" {
  name        = "${var.project_name}-redshift"
  description = "Private Redshift access, limited to the dbt runner security group."
  vpc_id      = data.aws_vpc.default.id
  egress      = []
  tags        = merge(local.common_tags, { Purpose = "Private data warehouse" })
}

resource "aws_vpc_security_group_ingress_rule" "redshift_from_dbt_runner" {
  security_group_id            = aws_security_group.redshift.id
  referenced_security_group_id = aws_security_group.dbt_runner.id
  ip_protocol                  = "tcp"
  from_port                    = 5439
  to_port                      = 5439
  description                  = "Allow dbt runner to connect to Redshift."
}

resource "aws_vpc_security_group_egress_rule" "dbt_runner_https" {
  security_group_id = aws_security_group.dbt_runner.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "Allow HTTPS access for image pulls and AWS APIs."
}

resource "aws_vpc_security_group_egress_rule" "dbt_runner_redshift" {
  security_group_id            = aws_security_group.dbt_runner.id
  referenced_security_group_id = aws_security_group.redshift.id
  ip_protocol                  = "tcp"
  from_port                    = 5439
  to_port                      = 5439
  description                  = "Allow dbt runner connections to Redshift."
}

resource "aws_iam_role" "redshift_s3_read" {
  name        = "${var.project_name}-redshift-s3-read"
  description = "Allows Redshift to read project raw snapshots for warehouse loading."
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = [
          "redshift-serverless.amazonaws.com",
          "redshift.amazonaws.com",
        ]
      }
      Action = "sts:AssumeRole"
      Condition = {
        StringEquals = {
          "aws:SourceAccount" = data.aws_caller_identity.current.account_id
        }
        StringLike = {
          "sts:ExternalId" = "arn:aws:redshift:${var.aws_region}:${data.aws_caller_identity.current.account_id}:dbuser:serverless-${data.aws_caller_identity.current.account_id}-*/IAMR:${aws_iam_role.dbt_runner_task.name}"
        }
      }
    }]
  })
  tags = merge(local.common_tags, { Purpose = "Read raw snapshots into Redshift" })
}

resource "aws_iam_role_policy" "redshift_s3_read" {
  name = "${var.project_name}-redshift-read-snapshots"
  role = aws_iam_role.redshift_s3_read.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "GetRawBucketRegion"
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation"]
        Resource = local.raw_bucket_arn
      },
      {
        Sid      = "ListSnapshotAndStagingPrefixes"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = local.raw_bucket_arn
        Condition = {
          StringLike = {
            "s3:prefix" = [
              "snapshots",
              "snapshots/*",
              "warehouse/staging",
              "warehouse/staging/*",
            ]
          }
        }
      },
      {
        Sid    = "ReadSnapshotAndStagingObjects"
        Effect = "Allow"
        Action = ["s3:GetObject"]
        Resource = [
          "${local.raw_bucket_arn}/snapshots/*",
          "${local.raw_bucket_arn}/warehouse/staging/*",
        ]
      }
    ]
  })
}

resource "aws_redshiftserverless_namespace" "warehouse" {
  namespace_name        = local.namespace_name
  db_name               = var.database_name
  admin_username        = "${var.project_name}_admin"
  manage_admin_password = true
  default_iam_role_arn  = aws_iam_role.redshift_s3_read.arn
  iam_roles             = [aws_iam_role.redshift_s3_read.arn]
  log_exports           = ["connectionlog", "userlog"]
  tags                  = merge(local.common_tags, { Purpose = "Serverless data warehouse" })

  depends_on = [
    aws_cloudwatch_log_group.redshift_connection,
    aws_cloudwatch_log_group.redshift_user,
  ]
}

resource "aws_redshiftserverless_workgroup" "warehouse" {
  workgroup_name      = local.namespace_name
  namespace_name      = aws_redshiftserverless_namespace.warehouse.namespace_name
  base_capacity       = 4
  max_capacity        = 4
  publicly_accessible = false
  subnet_ids          = data.aws_subnets.default.ids
  security_group_ids  = [aws_security_group.redshift.id]
  tags                = merge(local.common_tags, { Purpose = "Private serverless warehouse" })
}

resource "aws_redshiftserverless_usage_limit" "monthly_compute" {
  resource_arn  = aws_redshiftserverless_workgroup.warehouse.arn
  usage_type    = "serverless-compute"
  amount        = var.monthly_rpu_hour_limit
  period        = "monthly"
  breach_action = "deactivate"
}

resource "aws_ecr_repository" "dbt_runner" {
  name                 = "${var.project_name}-dbt-runner"
  image_tag_mutability = "MUTABLE"
  force_delete         = false

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

resource "aws_iam_openid_connect_provider" "github_actions" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
  tags           = merge(local.common_tags, { Purpose = "GitHub Actions OIDC" })
}

resource "aws_iam_role" "github_actions_ecr_publish" {
  name        = "${var.project_name}-github-ecr-publish"
  description = "Allows the main-branch GitHub Actions workflow to publish the Redshift runner image."
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Federated = aws_iam_openid_connect_provider.github_actions.arn
      }
      Action = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:dzumii@80643501/cdeBite@1493287940:ref:refs/heads/main"
        }
      }
    }]
  })
  tags = merge(local.common_tags, { Purpose = "GitHub Actions ECR publishing" })
}

resource "aws_iam_role_policy" "github_actions_ecr_publish" {
  name = "${var.project_name}-github-ecr-publish"
  role = aws_iam_role.github_actions_ecr_publish.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "GetECRAuthorizationToken"
        Effect   = "Allow"
        Action   = ["ecr:GetAuthorizationToken"]
        Resource = "*"
      },
      {
        Sid    = "PublishRunnerImage"
        Effect = "Allow"
        Action = [
          "ecr:BatchGetImage",
          "ecr:BatchCheckLayerAvailability",
          "ecr:CompleteLayerUpload",
          "ecr:InitiateLayerUpload",
          "ecr:PutImage",
          "ecr:UploadLayerPart",
        ]
        Resource = aws_ecr_repository.dbt_runner.arn
      },
    ]
  })
}

resource "aws_ecr_lifecycle_policy" "dbt_runner" {
  repository = aws_ecr_repository.dbt_runner.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep at most two untagged runner images."
      selection = {
        tagStatus   = "untagged"
        countType   = "imageCountMoreThan"
        countNumber = 2
      }
      action = {
        type = "expire"
      }
    }]
  })
}

resource "aws_ecs_cluster" "dbt_runner" {
  name = "${var.project_name}-dbt-runner"
  tags = merge(local.common_tags, { Purpose = "On-demand dbt Fargate tasks" })
}

resource "aws_cloudwatch_log_group" "dbt_runner" {
  name              = "/ecs/${var.project_name}-dbt-runner"
  retention_in_days = 30
  tags              = merge(local.common_tags, { Purpose = "dbt Fargate task logs" })
}

resource "aws_iam_role" "dbt_runner_execution" {
  name        = "${var.project_name}-dbt-runner-execution"
  description = "Allows ECS to pull the dbt image and write task logs."
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "ecs-tasks.amazonaws.com"
      }
      Action = "sts:AssumeRole"
    }]
  })
  tags = merge(local.common_tags, { Purpose = "ECS task execution" })
}

resource "aws_iam_role_policy" "dbt_runner_execution" {
  name = "${var.project_name}-dbt-runner-execution"
  role = aws_iam_role.dbt_runner_execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "PullRunnerImage"
        Effect   = "Allow"
        Action   = ["ecr:GetAuthorizationToken"]
        Resource = "*"
      },
      {
        Sid    = "ReadRunnerImage"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability",
          "ecr:BatchGetImage",
          "ecr:GetDownloadUrlForLayer",
        ]
        Resource = aws_ecr_repository.dbt_runner.arn
      },
      {
        Sid    = "WriteRunnerLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents",
        ]
        Resource = "${aws_cloudwatch_log_group.dbt_runner.arn}:log-stream:*"
      }
    ]
  })
}

resource "aws_iam_role" "dbt_runner_task" {
  name        = "${var.project_name}-dbt-runner-task"
  description = "Allows dbt to read staged manifests and use temporary Redshift IAM credentials."
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Service = "ecs-tasks.amazonaws.com"
      }
      Action = "sts:AssumeRole"
    }]
  })
  tags = merge(local.common_tags, { Purpose = "dbt runtime access" })
}

resource "aws_iam_role_policy" "dbt_runner_task" {
  name = "${var.project_name}-dbt-runner-task"
  role = aws_iam_role.dbt_runner_task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadStagedManifests"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${local.raw_bucket_arn}/warehouse/staging/current/*"
      },
      {
        Sid    = "GetTemporaryRedshiftCredentials"
        Effect = "Allow"
        Action = [
          "redshift-serverless:GetCredentials",
          "redshift-serverless:GetWorkgroup",
        ]
        Resource = [
          aws_redshiftserverless_workgroup.warehouse.arn,
          "arn:aws:redshift-serverless:${var.aws_region}:${data.aws_caller_identity.current.account_id}:dbname/${local.namespace_name}/${var.database_name}",
        ]
      }
    ]
  })
}

resource "aws_ecs_task_definition" "dbt_runner" {
  family                   = "${var.project_name}-dbt-runner"
  cpu                      = "256"
  memory                   = "1024"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  execution_role_arn       = aws_iam_role.dbt_runner_execution.arn
  task_role_arn            = aws_iam_role.dbt_runner_task.arn
  container_definitions = jsonencode([{
    name      = "dbt-runner"
    image     = "${aws_ecr_repository.dbt_runner.repository_url}:latest"
    essential = true
    environment = [
      { name = "AWS_REGION", value = var.aws_region },
      { name = "CDEBITE_DBT_TARGET", value = "redshift" },
      { name = "CDEBITE_RAW_S3_BUCKET", value = local.raw_bucket_name },
      { name = "CDEBITE_STAGING_S3_PREFIX", value = "warehouse/staging/current" },
      { name = "CDEBITE_REDSHIFT_HOST", value = aws_redshiftserverless_workgroup.warehouse.endpoint[0].address },
      { name = "CDEBITE_REDSHIFT_WORKGROUP", value = aws_redshiftserverless_workgroup.warehouse.workgroup_name },
      { name = "CDEBITE_REDSHIFT_DATABASE", value = var.database_name },
      { name = "CDEBITE_REDSHIFT_REGION", value = var.aws_region },
      { name = "CDEBITE_REDSHIFT_COPY_ROLE_ARN", value = aws_iam_role.redshift_s3_read.arn },
      { name = "CDEBITE_REDSHIFT_DB_ROLE", value = "cdebite_dbt" },
      { name = "CDEBITE_REDSHIFT_DB_USER", value = "IAMR:${aws_iam_role.dbt_runner_task.name}" },
      { name = "CDEBITE_REDSHIFT_TARGET_SCHEMA", value = "analytics" },
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.dbt_runner.name
        awslogs-region        = var.aws_region
        awslogs-stream-prefix = "dbt"
      }
    }
  }])
  tags = merge(local.common_tags, { Purpose = "On-demand dbt Fargate task" })

  depends_on = [
    aws_iam_role_policy.dbt_runner_execution,
    aws_iam_role_policy.dbt_runner_task,
  ]
}
