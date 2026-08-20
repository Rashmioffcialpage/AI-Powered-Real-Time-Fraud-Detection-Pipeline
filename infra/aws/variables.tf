variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "us-east-1"
}

variable "cluster_name" {
  description = "EKS cluster name"
  type        = string
  default     = "fraud-detection"
}

variable "environment" {
  description = "Deployment environment tag (demo/staging/prod)"
  type        = string
  default     = "demo"
}

variable "vpc_cidr" {
  description = "CIDR block for the VPC"
  type        = string
  default     = "10.42.0.0/16"
}

variable "eks_node_instance_types" {
  description = "Instance types for the EKS managed node group"
  type        = list(string)
  default     = ["t3.medium"]
}

variable "eks_node_desired_size" {
  description = "Desired EKS worker node count"
  type        = number
  default     = 3
}

variable "eks_node_min_size" {
  type    = number
  default = 2
}

variable "eks_node_max_size" {
  type    = number
  default = 6
}

variable "db_instance_class" {
  description = "RDS instance class — small on purpose, this is a demo/portfolio deployment, not a sized-for-load one"
  type        = string
  default     = "db.t4g.micro"
}

variable "db_name" {
  type    = string
  default = "fraud"
}

variable "db_username" {
  type    = string
  default = "fraud"
}

variable "db_password" {
  description = "RDS master password. Pass via TF_VAR_db_password or a secrets manager — never commit a real value."
  type        = string
  sensitive   = true
}

variable "redis_node_type" {
  description = "ElastiCache node type — small on purpose, see db_instance_class"
  type        = string
  default     = "cache.t4g.micro"
}

variable "ecr_repositories" {
  description = "One ECR repo per service image"
  type        = list(string)
  default     = ["transaction-api", "fraud-scorer", "fraud-decision"]
}
