resource "aws_s3_bucket" "lake" {
  bucket = var.lake_bucket_name

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket = aws_s3_bucket.lake.id

  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  depends_on = [aws_s3_bucket_versioning.lake]

  transition_default_minimum_object_size = "all_storage_classes_128K"

  # Raw snapshots are archived nightly into archive/raw.tar.zst and parsed into
  # bronze/; keep a 7-day buffer for failed-run recovery, then expire permanently.
  rule {
    id     = "expire-raw"
    status = "Enabled"

    filter {
      prefix = "raw/"
    }

    expiration {
      days = 7
    }

    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  # Transition daily raw.tar.zst archives to Glacier Deep Archive after 7 days.
  # Keep overwritten noncurrent versions for the 180-day Deep Archive minimum to
  # avoid early-deletion charges.
  rule {
    id     = "archive-to-deep-archive"
    status = "Enabled"

    filter {
      prefix = "archive/"
    }

    transition {
      days          = 7
      storage_class = "DEEP_ARCHIVE"
    }

    noncurrent_version_expiration {
      noncurrent_days = 180
    }
  }

  # Retain overwritten bronze Parquet versions for 30 days as a rollback window.
  rule {
    id     = "expire-bronze-noncurrent"
    status = "Enabled"

    filter {
      prefix = "bronze/"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  # Clean up orphaned delete markers left by versioned expirations and any
  # abandoned multipart uploads across the bucket.
  rule {
    id     = "cleanup-delete-markers-and-multipart"
    status = "Enabled"

    filter {}

    expiration {
      expired_object_delete_marker = true
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}
