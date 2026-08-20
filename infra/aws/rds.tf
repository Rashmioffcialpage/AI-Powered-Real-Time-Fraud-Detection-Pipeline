# Replaces the in-cluster Postgres StatefulSet (infra/k8s/02-postgres.yaml)
# for production, per the trade-off documented in TECHNICAL_DECISIONS.md #9.
# Same db name/user as platform-config's DATABASE_URL so swapping the
# ConfigMap value is the only change needed on the app side.

resource "aws_security_group" "rds" {
  name_prefix = "${var.cluster_name}-rds-"
  vpc_id      = module.vpc.vpc_id

  ingress {
    description     = "Postgres from EKS nodes"
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [module.eks.node_security_group_id]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Environment = var.environment }
}

module "rds" {
  source  = "terraform-aws-modules/rds/aws"
  version = "~> 6.0"

  identifier = "${var.cluster_name}-postgres"

  engine               = "postgres"
  engine_version       = "16"
  family               = "postgres16"
  major_engine_version = "16"
  instance_class       = var.db_instance_class

  allocated_storage     = 20
  max_allocated_storage = 100
  storage_encrypted     = true

  db_name  = var.db_name
  username = var.db_username
  password = var.db_password
  port     = 5432

  manage_master_user_password = false # explicit password var above; flip to true + drop var for Secrets Manager-managed rotation

  vpc_security_group_ids = [aws_security_group.rds.id]
  create_db_subnet_group = true
  subnet_ids              = module.vpc.private_subnets

  multi_az            = false # single-AZ for a demo deployment; set true for production
  deletion_protection = false # false for a portfolio/demo project so `terraform destroy` actually tears it down
  skip_final_snapshot = true

  tags = { Environment = var.environment }
}
