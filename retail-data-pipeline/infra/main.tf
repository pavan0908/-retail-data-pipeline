locals {
  name_prefix = "${var.project_name}-${var.environment}"
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name_prefix}"
  location = var.location
  tags     = var.tags
}

# Data Lake Storage Gen2 account backing the Bronze/Silver/Gold Delta tables
resource "azurerm_storage_account" "datalake" {
  name                     = replace("st${local.name_prefix}", "-", "")
  resource_group_name      = azurerm_resource_group.this.name
  location                 = azurerm_resource_group.this.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true # enables hierarchical namespace (ADLS Gen2)
  tags                     = var.tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "lake_zones" {
  for_each           = toset(["bronze", "silver", "gold"])
  name               = each.value
  storage_account_id = azurerm_storage_account.datalake.id
}

# Key Vault for storing pipeline secrets (connection strings, service principal creds)
resource "azurerm_key_vault" "this" {
  name                       = "kv-${local.name_prefix}"
  location                   = azurerm_resource_group.this.location
  resource_group_name        = azurerm_resource_group.this.name
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  soft_delete_retention_days = 30
  tags                       = var.tags
}

data "azurerm_client_config" "current" {}

# Azure Data Factory for orchestration/ingestion triggers
resource "azurerm_data_factory" "this" {
  name                = "adf-${local.name_prefix}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  tags                = var.tags
}

# Databricks workspace running the PySpark transform/aggregate jobs
resource "azurerm_databricks_workspace" "this" {
  name                = "dbw-${local.name_prefix}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  sku                 = "standard"
  tags                = var.tags
}

# Grant the Data Factory's managed identity access to read/write the lake
resource "azurerm_role_assignment" "adf_storage_contributor" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.this.identity[0].principal_id
}
