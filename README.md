# Build a Data Warehouse using AWS Glue, Amazon S3, and Amazon Redshift

![Python](https://img.shields.io/badge/Python-3.x-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.3.0-orange)
![AWS Glue](https://img.shields.io/badge/AWS%20Glue-ETL-yellow)
![Amazon S3](https://img.shields.io/badge/Amazon%20S3-Data%20Lake-green)
![Amazon Redshift](https://img.shields.io/badge/Amazon%20Redshift-Data%20Warehouse-red)

## Project Overview

This repository contains an AWS Glue ETL pipeline that loads sample AdventureWorks-style transactional data from Amazon S3 into an Amazon Redshift data warehouse.

The main implementation is in `pipeline.py`. It reads tab-separated source files from S3, applies column renaming and type casting with PySpark, checks the target Redshift tables for existing records, and inserts only new records into selected dimension and fact tables.

The repository also includes:

- Local sample source files under `data/`
- Redshift table DDL under `redshift/ddl.sql`
- AWS Glue support package files under `awsglue/`
- Architecture/schema diagrams under `diagram/`
- IAM pass-role policy example in `PassrolePolicy.json`

## Business Problem

Transactional systems are optimized for day-to-day operations, but analytics workloads usually require data to be organized into reporting-friendly tables. This project demonstrates a simple batch data warehouse loading process where operational sales and product data is transformed into dimension and fact tables in Amazon Redshift.

The implemented pipeline supports a basic analytical model for internet sales by loading product, customer, currency, promotion, sales territory, and sales transaction data into warehouse tables.

## Architecture / Workflow

```mermaid
flowchart LR
    A["Local source data files<br/>data/*.csv"] --> B["Amazon S3 bucket<br/>s3://data-source-ineuron/data/"]
    B --> C["AWS Glue ETL job<br/>pipeline.py"]
    C --> D["PySpark DataFrame transformations"]
    D --> E["AWS Glue DynamicFrames"]
    E --> F["Amazon Redshift<br/>ecommercedw database"]
    C --> G["Redshift temp directory<br/>s3://data-source-ineuron/redshift/tmp"]
```

The pipeline expects source files to be available in:

```text
s3://data-source-ineuron/data/
```

It writes to Redshift using the Glue connection name:

```text
ineuron-datawarehouse
```

and uses this temporary S3 location for Redshift load operations:

```text
s3://data-source-ineuron/redshift/tmp
```

## Tech Stack

| Category | Technology / File | Role |
| --- | --- | --- |
| Programming language | Python | Main ETL scripting language |
| Distributed processing | PySpark 3.3.0 | Reads source files, transforms columns, joins data, casts data types |
| ETL service | AWS Glue | Runtime environment for the ETL job |
| Object storage | Amazon S3 | Stores source files and Redshift temporary files |
| Data warehouse | Amazon Redshift | Target warehouse for dimensions and fact table |
| Packaging | `setup.py` | Defines the local `glue-redshift` package metadata |
| SQL DDL | `redshift/ddl.sql` | Creates warehouse tables |
| IAM policy example | `PassrolePolicy.json` | Shows an `iam:PassRole` policy template |

## Project Structure

| Path | Description |
| --- | --- |
| `pipeline.py` | Main AWS Glue ETL script. Reads S3 files, transforms data, checks Redshift for existing records, and writes new rows. |
| `redshift/ddl.sql` | Redshift DDL for dimension and fact tables. |
| `data/` | Local sample source files. Files use `.csv` extensions, but the ETL script reads them with tab delimiters. |
| `diagram/` | Existing project diagrams: data warehouse design and AdventureWorks OLTP schema image. |
| `awsglue/` | AWS Glue library/support package files included in the repository. |
| `requirements.txt` | Python dependencies: `pyspark==3.3.0`, `ipykernel`, and editable local package install. |
| `setup.py` | Python package setup for `glue-redshift`. |
| `PassrolePolicy.json` | IAM pass-role policy example with placeholders for account number and role name. |

## ETL Pipeline Explanation

The ETL process in `pipeline.py` follows the same general pattern for each target table:

1. Read a source file from S3 using Spark.
2. Assign meaningful column names to the raw file columns.
3. Select the columns needed for the warehouse table.
4. Rename source columns to match warehouse-oriented column names.
5. Cast selected fields to the expected data types.
6. Read the existing Redshift target table through the configured Glue connection.
7. Compare incoming rows with existing Redshift rows.
8. Convert the new records to a Glue `DynamicFrame`.
9. Write new records into Amazon Redshift using `write_dynamic_frame.from_jdbc_conf`.

```mermaid
flowchart TD
    A["Read tab-separated source file from S3"] --> B["Rename raw columns"]
    B --> C["Select required warehouse columns"]
    C --> D["Cast key, date, and numeric fields"]
    D --> E["Read existing Redshift table"]
    E --> F{"Does target table contain rows?"}
    F -->|Yes| G["Left join source data to existing Redshift data"]
    F -->|No| H["Use full transformed source DataFrame"]
    G --> I["Keep records not already present"]
    H --> J["Convert DataFrame to DynamicFrame"]
    I --> J
    J --> K["Write to Amazon Redshift"]
```

## Detailed Explanation of Major Components

### `pipeline.py`

`pipeline.py` is the primary ETL job. It initializes Spark, GlueContext, and Glue Job objects:

```python
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
```

It accepts the AWS Glue job argument:

```text
JOB_NAME
```

The script defines two helper functions:

| Function | Purpose |
| --- | --- |
| `directJDBCSource(...)` | Reads a Redshift table through a Glue connection and returns a Glue `DynamicFrame`. |
| `read_tsv(file_path)` | Reads a tab-separated file with Spark using `sep="\t"`. |

The following constants are hardcoded in the current implementation:

| Variable | Current value |
| --- | --- |
| S3 bucket | `data-source-ineuron` |
| Source prefix | `s3://data-source-ineuron/data/` |
| Redshift database | `ecommercedw` |
| Glue Redshift connection | `ineuron-datawarehouse` |
| Redshift temp directory | `s3://data-source-ineuron/redshift/tmp` |

### Dimension Loads

The pipeline loads these dimension tables:

| Target table | Source file | Main transformations |
| --- | --- | --- |
| `public.DimProductCategory` | `ProductCategory.csv` | Renames product category ID and row GUID, keeps category key and alternate key, casts category key to integer. |
| `public.dimproductsubcategory` | `ProductSubcategory.csv` | Renames subcategory, category, and GUID columns; casts product subcategory and category keys to integers. |
| `public.dimproduct` | `Product.csv` | Keeps product key, alternate key, subcategory key, and start date; casts keys to integers and start date to timestamp. |
| `public.DimCurrency` | `Currency.csv` | Maps currency code and currency name into currency key and alternate key columns. |
| `public.DimPromotion` | `SpecialOfferProduct.csv` | Uses special offer ID as promotion key and row GUID as promotion alternate key; casts promotion key to integer. |
| `public.DimSalesTerritory` | `SalesTerritory.csv` | Uses territory ID as sales territory key and row GUID as alternate key; casts key to integer. |
| `public.DimCustomer` | `Customer.csv` | Uses customer ID, territory ID, and row GUID for customer and territory-related columns; casts customer and territory keys to integers. |

### Fact Load

The pipeline loads one fact table:

| Target table | Source files | Description |
| --- | --- | --- |
| `public.FactInternetSales` | `SalesOrderDetail.csv`, `SalesOrderHeader.csv` | Joins sales order detail rows with sales order header rows using `SalesOrderId`, then selects product, customer, promotion, territory, order, quantity, price, tax, freight, carrier, and date fields. |

The fact table load casts:

- `OrderDate`, `DueDate`, and `ShipDate` to timestamp.
- `ProductKey`, `CustomerKey`, `PromotionKey`, `SalesTerritoryKey`, and `RevisionNumber` to integer.
- `OrderQuantity`, `UnitPrice`, `UnitPriceDiscount`, `TaxAmt`, and `Freight` to float.

### `redshift/ddl.sql`

The DDL file contains `CREATE TABLE` statements for the warehouse schema:

| Table | Purpose |
| --- | --- |
| `FactInternetSalesReason` | Bridge-style table for sales order numbers, line numbers, and sales reasons. |
| `DimProductCategory` | Product category dimension. |
| `DimProductSubCategory` | Product subcategory dimension with a foreign key to product category. |
| `DimProduct` | Product dimension with a foreign key to product subcategory. |
| `DimCurrency` | Currency dimension. |
| `DimDate` | Date dimension definition. |
| `DimPromotion` | Promotion dimension. |
| `DimSalesTerritory` | Sales territory dimension. |
| `DimGeography` | Geography dimension with a foreign key to sales territory. |
| `DimCustomer` | Customer dimension as defined in the DDL. |
| `FactInternetSales` | Internet sales fact table. |

### `data/`

The `data/` directory contains local sample source files for many AdventureWorks-style entities, including products, customers, sales orders, territories, employees, vendors, and other operational tables.

The ETL script currently uses this subset:

```text
ProductCategory.csv
ProductSubcategory.csv
Product.csv
Currency.csv
SpecialOfferProduct.csv
SalesTerritory.csv
Customer.csv
SalesOrderDetail.csv
SalesOrderHeader.csv
```

### `awsglue/`

The `awsglue/` directory contains AWS Glue-related Python modules such as `context.py`, `dynamicframe.py`, `job.py`, transforms, and utility modules. These files support local packaging/imports for Glue-style code in this repository.

### `PassrolePolicy.json`

`PassrolePolicy.json` contains an IAM policy example for allowing `iam:PassRole`. The placeholders must be replaced with the AWS account number and IAM role name before use:

```json
{
  "Action": "iam:PassRole",
  "Resource": "arn:aws:iam::<accountnumber>:role/<RoleName>"
}
```

## AWS Services Used

| AWS service | Role in this project |
| --- | --- |
| Amazon S3 | Stores the source data files under the configured `data/` prefix and provides the temporary directory used by Redshift writes. |
| AWS Glue | Runs the ETL script with Spark and provides GlueContext, DynamicFrame, job initialization, logging, and Redshift connection support. |
| Amazon Redshift | Stores the final data warehouse tables created from `redshift/ddl.sql`. |
| AWS IAM | Provides the permission model required for Glue to access S3, use the Redshift connection, and pass the configured execution role. |

## Data Flow

```mermaid
flowchart TD
    S3["Amazon S3 source files"] --> PC["DimProductCategory"]
    S3 --> PSC["DimProductSubCategory"]
    S3 --> P["DimProduct"]
    S3 --> C["DimCurrency"]
    S3 --> PR["DimPromotion"]
    S3 --> ST["DimSalesTerritory"]
    S3 --> CU["DimCustomer"]
    S3 --> SOD["SalesOrderDetail.csv"]
    S3 --> SOH["SalesOrderHeader.csv"]
    SOD --> JOIN["Join on SalesOrderId"]
    SOH --> JOIN
    JOIN --> FIS["FactInternetSales"]
    PC --> RS["Amazon Redshift Data Warehouse"]
    PSC --> RS
    P --> RS
    C --> RS
    PR --> RS
    ST --> RS
    CU --> RS
    FIS --> RS
```

The implemented warehouse load can be summarized as:

```mermaid
erDiagram
    DimProductCategory ||--o{ DimProductSubCategory : contains
    DimProductSubCategory ||--o{ DimProduct : contains
    DimProduct ||--o{ FactInternetSales : referenced_by
    DimPromotion ||--o{ FactInternetSales : referenced_by
    DimSalesTerritory ||--o{ FactInternetSales : referenced_by
    DimCustomer ||--o{ FactInternetSales : referenced_by

    DimProductCategory {
        int ProductCategoryKey
        varchar ProductCategoryAlternateKey
    }

    DimProductSubCategory {
        int ProductSubCategoryKey
        varchar ProductSubCategoryAlternateKey
        int ProductCategoryKey
    }

    DimProduct {
        int ProductKey
        varchar ProductAlternateKey
        int ProductSubCategoryKey
        timestamp StartDate
    }

    DimCustomer {
        int CustomerKey
        varchar CustomerAlternateKey
    }

    DimCurrency {
        varchar CurrencyKey
        varchar CurrencyAlternateKey
    }

    DimPromotion {
        int PromotionKey
        varchar PromotionAlternateKey
    }

    DimSalesTerritory {
        int SalesTerritoryKey
        varchar SalesTerritoryAlternateKey
    }

    FactInternetSales {
        int ProductKey
        int CustomerKey
        int PromotionKey
        int SalesTerritoryKey
        varchar SalesOrderNumber
        int RevisionNumber
        real OrderQuantity
        real UnitPrice
        real UnitPriceDiscount
        real TaxAmt
        real Freight
        varchar CarrierTrackingNumber
        timestamp OrderDate
        timestamp DueDate
        timestamp ShipDate
    }
```

## Installation & Setup

### 1. Clone the repository

```bash
git clone <repository-url>
cd Build-a-Data-warehouse-using-AWS-Glue-S3-amazon-Redshift
```

### 2. Install local Python dependencies for development

```bash
pip install -r requirements.txt
```

The requirements file installs:

```text
pyspark==3.3.0
ipykernel
-e .
```

### 3. Prepare Amazon S3 source data

Upload the required source files from `data/` to the S3 location expected by the script:

```text
s3://data-source-ineuron/data/
```

Required files for the current pipeline:

```text
ProductCategory.csv
ProductSubcategory.csv
Product.csv
Currency.csv
SpecialOfferProduct.csv
SalesTerritory.csv
Customer.csv
SalesOrderDetail.csv
SalesOrderHeader.csv
```

### 4. Create Redshift tables

Run the SQL statements in:

```text
redshift/ddl.sql
```

against the target Redshift database:

```text
ecommercedw
```

### 5. Configure AWS Glue connection

Create or use an AWS Glue connection named:

```text
ineuron-datawarehouse
```

The connection must point to the Amazon Redshift cluster/database used by the ETL job.

### 6. Configure IAM permissions

The Glue job role needs access to:

- The S3 source path.
- The S3 Redshift temporary path.
- The Glue Redshift connection.
- The Redshift target.
- `iam:PassRole`, where required by the AWS setup.

`PassrolePolicy.json` provides a pass-role policy template with placeholders for the AWS account number and IAM role name.

## How to Run

This project is designed to run as an AWS Glue job.

At minimum, the Glue job must run `pipeline.py` and provide the `JOB_NAME` argument expected by the script:

```bash
--JOB_NAME <glue-job-name>
```

The job uses the hardcoded S3 bucket, Redshift database, Glue connection, and Redshift temporary directory values defined in `pipeline.py`.

Execution order inside the script:

1. Initialize Spark and AWS Glue job context.
2. Load product category dimension.
3. Load product subcategory dimension.
4. Load product dimension.
5. Load currency dimension.
6. Load promotion dimension.
7. Load sales territory dimension.
8. Load customer dimension.
9. Load internet sales fact table.
10. Commit the Glue job.

## Output

The pipeline writes transformed records into Amazon Redshift.

Implemented target tables:

```text
public.DimProductCategory
public.DimProductSubCategory
public.DimProduct
public.DimCurrency
public.DimPromotion
public.DimSalesTerritory
public.DimCustomer
public.FactInternetSales
```

For each load, the script checks the existing target table and inserts rows that are not already present based on the implemented key comparison logic.

## Folder Structure

```text
.
|-- README.md
|-- pipeline.py
|-- requirements.txt
|-- setup.py
|-- PassrolePolicy.json
|-- awsglue/
|   |-- context.py
|   |-- dynamicframe.py
|   |-- job.py
|   |-- transforms/
|   |-- dataframe_transforms/
|   `-- scripts/
|-- data/
|   |-- ProductCategory.csv
|   |-- ProductSubcategory.csv
|   |-- Product.csv
|   |-- Currency.csv
|   |-- SpecialOfferProduct.csv
|   |-- SalesTerritory.csv
|   |-- Customer.csv
|   |-- SalesOrderDetail.csv
|   |-- SalesOrderHeader.csv
|   `-- additional sample source files
|-- diagram/
|   |-- AdvWorksOLTPSchemaVisio.webp
|   `-- DW-Design.jpg
|-- glue_redshift.egg-info/
`-- redshift/
    `-- ddl.sql
```

## Key Features

- Batch ETL pipeline implemented with AWS Glue and PySpark.
- Reads source files from Amazon S3.
- Handles tab-separated source files with `.csv` file names.
- Loads selected dimension tables and one internet sales fact table.
- Performs column renaming, column selection, and data type casting.
- Joins sales order detail and sales order header data to create `FactInternetSales`.
- Checks existing Redshift records before inserting new records.
- Writes to Amazon Redshift using Glue DynamicFrames and JDBC connection configuration.
- Includes Redshift DDL for the warehouse tables.
- Includes local sample source data and existing architecture/schema diagrams.

## Screenshots/Diagrams

The repository includes two diagram files:

| File | Description |
| --- | --- |
| `diagram/DW-Design.jpg` | Data warehouse design diagram included with the project. |
| `diagram/AdvWorksOLTPSchemaVisio.webp` | AdventureWorks OLTP schema diagram included with the project. |

### Data Warehouse Design

![Data Warehouse Design](diagram/DW-Design.jpg)

### AdventureWorks OLTP Schema

![AdventureWorks OLTP Schema](diagram/AdvWorksOLTPSchemaVisio.webp)

## Implementation Notes

- The source files are named `.csv`, but the ETL script reads them as tab-separated files.
- The current script uses hardcoded AWS resource names for the S3 bucket, Redshift database, Glue connection, and temporary S3 directory.
- `redshift/ddl.sql` includes table definitions beyond the tables actively loaded by `pipeline.py`, including `DimDate`, `DimGeography`, and `FactInternetSalesReason`.
- The current `DimCustomer` transformation writes `customerKey`, `salesTerritoryKey`, and `customerAlternateKey`, while the provided DDL defines `CustomerKey`, `CustomerAlternateKey`, and `GeographyKey`.
- The ETL script implements append-style loading of records that are not already present in the target tables according to its existing join/filter logic.

## Learning Outcomes

This project demonstrates:

- Building a basic data warehouse loading pipeline with AWS Glue and PySpark.
- Reading structured source data from Amazon S3.
- Preparing dimension and fact tables for Amazon Redshift.
- Applying common ETL transformations such as renaming, selecting, joining, and type casting.
- Using Glue DynamicFrames to write transformed data into Redshift.
- Defining warehouse tables with SQL DDL.
- Understanding how operational sales data can be reshaped into analytics-oriented warehouse tables.
