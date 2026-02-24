output "pipeline_bucket" {
  value = aws_s3_bucket.pipeline.bucket
}

output "stage_b_queue_url" {
  value = aws_sqs_queue.stage_b_tasks.id
}

output "stage_b_queue_arn" {
  value = aws_sqs_queue.stage_b_tasks.arn
}

output "batch_job_queue_arn" {
  value = aws_batch_job_queue.main.arn
}

output "batch_job_definition_arn" {
  value = aws_batch_job_definition.pipeline.arn
}

output "ecr_repository_url" {
  value = aws_ecr_repository.pipeline.repository_url
}

