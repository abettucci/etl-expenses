# Divi application layer. It is intentionally separate from main.tf: current
# Gmail/Telegram ETL endpoints and their deployment stay untouched.

variable "divi_frontend_bucket_name" {
  type = string
}

variable "divi_frontend_origin" {
  type    = string
  default = "http://localhost:5173"

  validation {
    condition     = can(regex("^https://[^/]+$", var.divi_frontend_origin)) || var.divi_frontend_origin == "http://localhost:5173"
    error_message = "divi_frontend_origin debe ser el origen HTTPS exacto de Vercel, sin barra final."
  }
}

variable "divi_google_client_id" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_google_client_secret" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_cognito_domain_prefix" {
  type    = string
  default = "divi-expenses-app"

  validation {
    condition     = can(regex("^[a-z0-9-]{1,63}$", var.divi_cognito_domain_prefix))
    error_message = "divi_cognito_domain_prefix sólo admite minúsculas, números y guiones (1-63 caracteres)."
  }
}

variable "divi_mp_access_token" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_mp_webhook_secret" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_mp_premium_plan_id" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_mp_oauth_client_id" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_mp_oauth_client_secret" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_mp_oauth_redirect_uri" {
  type      = string
  default   = ""
  sensitive = true
}

# The ETL warehouse is personal financial data. Forecast access remains off
# until a Cognito subject is explicitly linked to that data source.
variable "divi_finance_forecast_enabled" {
  type    = bool
  default = false
}

variable "divi_finance_forecast_owner_sub" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_gmail_oauth_client_id" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_gmail_oauth_client_secret" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_binance_regional_function_arn" {
  type    = string
  default = ""
}

# Separate token from the personal ETL bot. The group bot is intentionally a
# distinct webhook so audio/photo ingestion keeps its current trust boundary.
variable "divi_group_bot_token" {
  type      = string
  default   = ""
  sensitive = true
}

variable "divi_group_bot_webhook_secret" {
  type      = string
  default   = ""
  sensitive = true
}

# Shared with the WhatsApp sidecar (SHARED_SECRET there). The sidecar signs each
# message with it; the API refuses anything unsigned. Empty keeps the route closed.
variable "divi_whatsapp_shared_secret" {
  type      = string
  default   = ""
  sensitive = true
}

locals {
  divi_google_enabled     = var.divi_google_client_id != "" && var.divi_google_client_secret != ""
  divi_identity_providers = local.divi_google_enabled ? ["COGNITO", "Google"] : ["COGNITO"]
}

resource "aws_dynamodb_table" "divi_application" {
  name         = "divi-application"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled = true
  }

  tags = {
    Name      = "divi-application"
    Component = "transactional-app"
  }
}

resource "aws_dynamodb_table" "divi_user_connections" {
  name         = "divi-user-connections"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }
}

resource "aws_cognito_user_pool" "divi" {
  name                     = "divi-users"
  username_attributes      = ["email"]
  auto_verified_attributes = ["email"]
  mfa_configuration        = "OFF"

  password_policy {
    minimum_length    = 12
    require_lowercase = true
    require_uppercase = true
    require_numbers   = true
    require_symbols   = false
  }

  schema {
    attribute_data_type = "String"
    name                = "name"
    required            = true
    mutable             = true

    string_attribute_constraints {
      min_length = 1
      max_length = 80
    }
  }
}

resource "aws_cognito_identity_provider" "google" {
  count         = local.divi_google_enabled ? 1 : 0
  user_pool_id  = aws_cognito_user_pool.divi.id
  provider_name = "Google"
  provider_type = "Google"

  provider_details = {
    client_id        = var.divi_google_client_id
    client_secret    = var.divi_google_client_secret
    authorize_scopes = "openid email profile"
  }

  attribute_mapping = {
    email    = "email"
    name     = "name"
    username = "sub"
  }
}

resource "aws_cognito_user_pool_client" "divi_web" {
  name                                 = "divi-web"
  user_pool_id                         = aws_cognito_user_pool.divi.id
  generate_secret                      = false
  supported_identity_providers         = local.divi_identity_providers
  allowed_oauth_flows_user_pool_client = true
  allowed_oauth_flows                  = ["code"]
  allowed_oauth_scopes                 = ["openid", "email", "profile"]
  callback_urls                        = ["${var.divi_frontend_origin}/auth/callback"]
  logout_urls                          = ["${var.divi_frontend_origin}/"]
  explicit_auth_flows                  = ["ALLOW_USER_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
  prevent_user_existence_errors        = "ENABLED"

  depends_on = [aws_cognito_identity_provider.google]
}

resource "aws_cognito_user_pool_domain" "divi" {
  domain       = var.divi_cognito_domain_prefix
  user_pool_id = aws_cognito_user_pool.divi.id
}

resource "aws_secretsmanager_secret" "divi_mercadopago" {
  name        = "divi/mercadopago"
  description = "Mercado Pago credentials for Divi application payments"
}

resource "aws_secretsmanager_secret_version" "divi_mercadopago" {
  secret_id = aws_secretsmanager_secret.divi_mercadopago.id
  secret_string = jsonencode({
    access_token        = var.divi_mp_access_token
    webhook_secret      = var.divi_mp_webhook_secret
    premium_plan_id     = var.divi_mp_premium_plan_id
    oauth_client_id     = var.divi_mp_oauth_client_id
    oauth_client_secret = var.divi_mp_oauth_client_secret
    oauth_redirect_uri  = var.divi_mp_oauth_redirect_uri
  })
}

resource "aws_secretsmanager_secret" "divi_group_bot" {
  name        = "divi/group-bot"
  description = "Telegram token and webhook secret for the isolated Divi Groups bot"
}

resource "aws_secretsmanager_secret_version" "divi_group_bot" {
  secret_id = aws_secretsmanager_secret.divi_group_bot.id
  secret_string = jsonencode({
    telegram_bot_token      = var.divi_group_bot_token
    telegram_webhook_secret = var.divi_group_bot_webhook_secret
  })
}

resource "aws_ssm_parameter" "divi_gmail_oauth" {
  name        = "/divi/gmail-oauth"
  description = "OAuth client used for per-user Gmail connections"
  type        = "SecureString"
  value = jsonencode({
    client_id     = var.divi_gmail_oauth_client_id
    client_secret = var.divi_gmail_oauth_client_secret
  })
}

variable "divi_finance_bot_username" {
  type    = string
  default = ""
}

variable "divi_groups_bot_username" {
  type    = string
  default = ""
}

resource "aws_iam_role_policy" "divi_application" {
  name = "divi-application-store-and-payments"
  role = aws_iam_role.lambda_exec.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = aws_lambda_function.ai_agent.arn
      },
      {
        Effect = "Allow"
        Action = [
          "dynamodb:GetItem",
          "dynamodb:PutItem",
          "dynamodb:UpdateItem",
          "dynamodb:DeleteItem",
          "dynamodb:Query",
          "dynamodb:Scan",
          "dynamodb:TransactWriteItems"
        ]
        Resource = aws_dynamodb_table.divi_application.arn
      },
      {
        Effect = "Allow"
        Action = ["secretsmanager:GetSecretValue"]
        Resource = [
          aws_secretsmanager_secret.divi_mercadopago.arn,
          aws_secretsmanager_secret.divi_group_bot.arn,
        ]
      }
    ]
  })
}

# User connection credentials must not be readable by the legacy ETL's shared role.
resource "aws_iam_role" "divi_api" {
  name = "divi-app-api-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "divi_api_logs" {
  role       = aws_iam_role.divi_api.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "divi_api" {
  name = "divi-api-user-connections"
  role = aws_iam_role.divi_api.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = compact([aws_lambda_function.ai_agent.arn, var.divi_binance_regional_function_arn])
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:Query", "dynamodb:Scan", "dynamodb:TransactWriteItems"]
        Resource = [aws_dynamodb_table.divi_application.arn, aws_dynamodb_table.divi_user_connections.arn]
      },
      {
        Effect = "Allow"
        Action = ["secretsmanager:GetSecretValue"]
        Resource = [
          aws_secretsmanager_secret.divi_mercadopago.arn,
          aws_secretsmanager_secret.divi_group_bot.arn,
          "arn:aws:secretsmanager:${var.AWS_REGION}:${var.AWS_ACCOUNT_ID}:secret:gcp_sa_api_credentials-*"
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["ssm:PutParameter", "ssm:GetParameter", "ssm:DeleteParameter"]
        Resource = [
          "arn:aws:ssm:${var.AWS_REGION}:${var.AWS_ACCOUNT_ID}:parameter/divi/user-connections/*",
          "arn:aws:ssm:${var.AWS_REGION}:${var.AWS_ACCOUNT_ID}:parameter/divi/gmail-oauth",
        ]
      },
      {
        Effect    = "Allow"
        Action    = ["kms:Decrypt", "kms:Encrypt"]
        Resource  = "*"
        Condition = { StringEquals = { "kms:ViaService" = "ssm.${var.AWS_REGION}.amazonaws.com" } }
      },
      {
        Effect   = "Allow"
        Action   = ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
        Resource = aws_ecr_repository.lambda_images.arn
      }
    ]
  })
}

resource "aws_lambda_function" "divi_app_api" {
  function_name = "divi_app_api"
  description   = "Authenticated API for Divi groups, gifts, pools and Premium"
  role          = aws_iam_role.divi_api.arn
  package_type  = "Image"
  image_uri     = "${aws_ecr_repository.lambda_images.repository_url}:app_api-latest"
  timeout       = 30
  memory_size   = 512

  environment {
    variables = {
      APP_TABLE                      = aws_dynamodb_table.divi_application.name
      CONNECTIONS_TABLE              = aws_dynamodb_table.divi_user_connections.name
      FRONTEND_ORIGIN                = var.divi_frontend_origin
      MP_SECRET_ARN                  = aws_secretsmanager_secret.divi_mercadopago.arn
      DIVI_GROUP_BOT_SECRET_ARN      = aws_secretsmanager_secret.divi_group_bot.arn
      DIVI_WHATSAPP_SHARED_SECRET    = var.divi_whatsapp_shared_secret
      MP_WEBHOOK_BASE_URL            = aws_apigatewayv2_api.divi.api_endpoint
      FINANCE_FORECAST_ENABLED       = tostring(var.divi_finance_forecast_enabled)
      FINANCE_AGENT_FUNCTION_NAME    = aws_lambda_function.ai_agent.function_name
      FINANCE_BOT_USERNAME           = var.divi_finance_bot_username
      GROUPS_BOT_USERNAME            = var.divi_groups_bot_username
      FINANCE_FORECAST_OWNER_SUB     = var.divi_finance_forecast_owner_sub
      FINANCE_FORECAST_GCP_SECRET_ID = "gcp_sa_api_credentials"
      GCP_PROJECT_ID                 = var.GCP_PROJECT_ID
      BQ_DATASET_PROD                = "PRD"
      BQ_LOCATION                    = "US"
      GMAIL_OAUTH_SECRET_ARN         = aws_ssm_parameter.divi_gmail_oauth.name
      GMAIL_OAUTH_CALLBACK_URL       = "${aws_apigatewayv2_api.divi.api_endpoint}/v1/integrations/gmail/callback"
      BINANCE_REGIONAL_FUNCTION_ARN  = var.divi_binance_regional_function_arn
      FINANCE_MERCHANT_MAPPING_ENABLED       = tostring(var.divi_finance_forecast_enabled)
      FINANCE_MERCHANT_MAPPING_OWNER_SUB    = var.divi_finance_forecast_owner_sub
      FINANCE_MERCHANT_MAPPING_REVIEW_TABLE = "comercio_mapping_review_queue"
      FINANCE_MERCHANT_MAPPING_UNMAPPED_TABLE = "comercio_unmapped_queue"
      MERCHANT_PLACES_ENABLED               = tostring(var.GOOGLE_PLACES_API_KEY != "")
      GOOGLE_PLACES_API_KEY                 = var.GOOGLE_PLACES_API_KEY
    }
  }

  depends_on = [
    aws_iam_role_policy.divi_api,
    aws_iam_role_policy_attachment.divi_api_logs,
    aws_secretsmanager_secret_version.divi_mercadopago,
    aws_secretsmanager_secret_version.divi_group_bot
  ]
}

resource "aws_apigatewayv2_api" "divi" {
  name          = "divi-app-api"
  protocol_type = "HTTP"

  cors_configuration {
    allow_origins = [var.divi_frontend_origin]
    allow_methods = ["GET", "POST", "PATCH", "PUT", "DELETE", "OPTIONS"]
    allow_headers = ["authorization", "content-type"]
    max_age       = 86400
  }
}

resource "aws_apigatewayv2_integration" "divi" {
  api_id                 = aws_apigatewayv2_api.divi.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.divi_app_api.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_authorizer" "divi" {
  api_id           = aws_apigatewayv2_api.divi.id
  authorizer_type  = "JWT"
  identity_sources = ["$request.header.Authorization"]
  name             = "divi-cognito"

  jwt_configuration {
    audience = [aws_cognito_user_pool_client.divi_web.id]
    issuer   = "https://${aws_cognito_user_pool.divi.endpoint}"
  }
}

resource "aws_apigatewayv2_route" "divi_authenticated" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "ANY /v1/{proxy+}"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "JWT"
  authorizer_id      = aws_apigatewayv2_authorizer.divi.id
}

# The JWT catch-all above would otherwise authorize browser preflight
# requests. HTTP API then applies cors_configuration to this unauthenticated
# route and returns the negotiated CORS headers before invoking the Lambda.
resource "aws_apigatewayv2_route" "divi_preflight" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "OPTIONS /v1/{proxy+}"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "NONE"
}

resource "aws_apigatewayv2_route" "divi_payment_webhook" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "POST /v1/webhooks/mercadopago/payments"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "NONE"
}

resource "aws_apigatewayv2_route" "divi_subscription_webhook" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "POST /v1/webhooks/mercadopago/subscriptions"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "NONE"
}

resource "aws_apigatewayv2_route" "divi_oauth_callback" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "GET /v1/mercadopago/oauth/callback"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "NONE"
}

resource "aws_apigatewayv2_route" "divi_gmail_oauth_callback" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "GET /v1/integrations/gmail/callback"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "NONE"
}

# Exact route takes precedence over the authenticated /v1/{proxy+} route.
# Telegram's secret header is verified inside the Lambda handler.
resource "aws_apigatewayv2_route" "divi_group_bot_telegram" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "POST /v1/group-bot/telegram"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "NONE"
}

# Same idea for WhatsApp: the sidecar's HMAC signature is checked in the handler.
resource "aws_apigatewayv2_route" "divi_group_bot_whatsapp" {
  api_id             = aws_apigatewayv2_api.divi.id
  route_key          = "POST /v1/group-bot/whatsapp"
  target             = "integrations/${aws_apigatewayv2_integration.divi.id}"
  authorization_type = "NONE"
}

resource "aws_lambda_permission" "divi_api" {
  statement_id  = "AllowDiviHttpApi"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.divi_app_api.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.divi.execution_arn}/*/*"
}

resource "aws_apigatewayv2_stage" "divi" {
  api_id      = aws_apigatewayv2_api.divi.id
  name        = "$default"
  auto_deploy = true
}

resource "aws_s3_bucket" "divi_frontend" {
  bucket = var.divi_frontend_bucket_name

  tags = {
    Name = "divi-frontend"
  }
}

resource "aws_s3_bucket_public_access_block" "divi_frontend" {
  bucket                  = aws_s3_bucket.divi_frontend.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_cloudfront_origin_access_control" "divi" {
  name                              = "divi-frontend-oac"
  description                       = "CloudFront-only access to Divi SPA"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

resource "aws_cloudfront_distribution" "divi" {
  enabled             = true
  default_root_object = "index.html"

  origin {
    domain_name              = aws_s3_bucket.divi_frontend.bucket_regional_domain_name
    origin_id                = "divi-s3"
    origin_access_control_id = aws_cloudfront_origin_access_control.divi.id
  }

  default_cache_behavior {
    allowed_methods        = ["GET", "HEAD", "OPTIONS"]
    cached_methods         = ["GET", "HEAD"]
    target_origin_id       = "divi-s3"
    viewer_protocol_policy = "redirect-to-https"
    cache_policy_id        = "658327ea-f89d-4fab-a63d-7e88639e58f6"
  }

  custom_error_response {
    error_code         = 403
    response_code      = 200
    response_page_path = "/index.html"
  }

  custom_error_response {
    error_code         = 404
    response_code      = 200
    response_page_path = "/index.html"
  }

  restrictions {
    geo_restriction {
      restriction_type = "none"
    }
  }

  viewer_certificate {
    cloudfront_default_certificate = true
  }
}

resource "aws_s3_bucket_policy" "divi_frontend" {
  bucket = aws_s3_bucket.divi_frontend.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "cloudfront.amazonaws.com" }
      Action    = "s3:GetObject"
      Resource  = "${aws_s3_bucket.divi_frontend.arn}/*"
      Condition = {
        StringEquals = {
          "AWS:SourceArn" = aws_cloudfront_distribution.divi.arn
        }
      }
    }]
  })
}

output "divi_api_url" {
  value = aws_apigatewayv2_api.divi.api_endpoint
}

output "divi_frontend_url" {
  value = "https://${aws_cloudfront_distribution.divi.domain_name}"
}

output "divi_cognito_issuer" {
  value = "https://${aws_cognito_user_pool.divi.endpoint}"
}

output "divi_cognito_client_id" {
  value = aws_cognito_user_pool_client.divi_web.id
}
