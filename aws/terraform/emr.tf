resource "aws_emrserverless_application" "spark" {
  name          = "${local.name}-spark"
  release_label = "emr-7.2.0" # Spark 3.5
  type          = "spark"

  maximum_capacity { # hard ceiling = cost ceiling
    cpu    = "8 vCPU"
    memory = "32 GB"
  }
  auto_start_configuration { enabled = true }
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 5
  }
}
