variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "location" {
  description = "Azure region for all resources"
  type        = string
  default     = "eastus2"
}

variable "project_name" {
  description = "Short project identifier used in resource naming"
  type        = string
  default     = "retailetl"
}

variable "data_factory_sku" {
  description = "SKU tier for Azure Data Factory integration runtime"
  type        = string
  default     = "Basic"
}

variable "tags" {
  description = "Common resource tags"
  type        = map(string)
  default = {
    project = "retail-sales-etl"
    owner   = "data-engineering"
  }
}
