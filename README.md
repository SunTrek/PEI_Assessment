# E-commerce sales pipeline for Databricks Free Edition

This package is prepared for Databricks Free Edition's serverless Python notebooks. It includes the notebook, shared PySpark code, pytest tests, run instructions, and the supplied datasets.

## Package contents

- `ecommerce_sales_pipeline.ipynb`: Free Edition notebook. It uses a Unity Catalog Volume for inputs and writes Delta tables.
- `ecommerce_pipeline.py`: DataFrame-based PySpark cleaning, validation, joins, and aggregations imported by the notebook and tests.
- `tests/test_ecommerce_pipeline.py`: pytest unit tests. The fixture reuses the active notebook Spark session and does not stop it.
- `requirements-test.txt`: pytest dependency for running the tests.
- `data/Customer.csv`: CSV conversion of the supplied Excel workbook for broad serverless compatibility.
- `data/Orders.json` and `data/Products.csv`: supplied source datasets.
- `data/Customer.xlsx`: original customer workbook, retained as source reference. The Free Edition notebook reads `Customer.csv`.

Before raw Delta writes, the notebook normalizes source headers to lower snake_case while preserving the values. For example, `Customer ID` becomes `customer_id`, `Customer Name` becomes `customer_name`, `Postal Code` becomes `postal_code`, and `Sub-Category` becomes `sub_category`. This avoids Delta's invalid-column-name error for spaces and punctuation.

## Import and run in Free Edition

Free Edition provides serverless compute only. Use a Python notebook attached to the default serverless compute; this pipeline uses PySpark DataFrame and SQL APIs and does not require custom compute, JARs, DBFS mounts, or external network downloads. Free Edition restricts outbound internet access, so upload the provided files through the workspace UI. [Free Edition overview and limits](https://docs.databricks.com/aws/en/getting-started/free-edition), [serverless limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations).

1. Download the package ZIP and import it into a Workspace folder. Databricks unpacks imported ZIP files and recreates their folder structure. [Import workspace files](https://docs.databricks.com/aws/en/files/workspace-basics).
2. In Catalog Explorer, identify your workspace catalog. Free Edition users have a workspace catalog and `default` schema. Create a volume in that schema, or let the notebook's setup cell create one.
3. Open `ecommerce_sales_pipeline.ipynb` and set these widgets in the setup cell:
   - `catalog`: your workspace catalog name from Catalog Explorer.
   - `schema`: `default` for the simplest Free Edition setup.
   - `volume`: `ecommerce_sales_input` or another valid volume name.
   - `project_root`: the absolute Workspace folder path containing `ecommerce_pipeline.py`, for example `/Workspace/Users/you@example.com/ecommerce_sales`.
4. Run the setup cell. It creates the volume if needed and prints the input path.
5. Upload `Customer.csv`, `Orders.json`, and `Products.csv` from the imported `data/` folder to the displayed Volume path. Use **Add or upload data → Upload files to a volume**. Upload files into the volume root, not a subfolder. [Upload files to a Volume](https://docs.databricks.com/aws/en/volumes/volume-files).
6. Run the remaining notebook cells. The notebook reads the sources, writes raw Delta tables, builds the enriched and aggregate tables, and displays/persists the four requested SQL summaries.

On serverless compute, the working directory is not guaranteed. The notebook therefore imports the shared module from the absolute `project_root` widget path. [Workspace Python modules on serverless](https://docs.databricks.com/aws/en/files/workspace-modules).

## Test the pipeline with pytest

If pytest is not already available in the notebook environment, install it in a separate Python cell and rerun the notebook session:

```python
%pip install pytest
```

Then run the following in a Python cell, replacing the path with the same Workspace folder used for `project_root`:

```python
import sys
import pytest

project_root = "/Workspace/Users/you@example.com/ecommerce_sales"
sys.path.insert(0, project_root)
exit_code = pytest.main(["-v", f"{project_root}/tests"])
assert exit_code == pytest.ExitCode.OK, "E-commerce pipeline tests failed"
```

The suite covers Delta-safe header normalization and collision detection, profit rounding (including negative profit), date/year extraction, duplicate order-line quarantine, malformed required fields, conflicting and duplicate dimensions, unmapped product retention, customer/product pair deduplication, aggregate grouping, and identifier validation.

For a local Python environment with PySpark, Java, and pytest installed, run from the package folder:

```powershell
python -m pytest tests -v
```

## Tables created

All tables are saved under the selected `<catalog>.<schema>` in Delta format. The notebook uses overwrite mode for a full refresh.

| Table | Purpose |
|---|---|
| `raw_customers`, `raw_orders`, `raw_products` | Source rows before business cleanup. |
| `dim_customers`, `dim_products` | Unique customer/product keys used for enrichment. |
| `customer_product_enriched` | Distinct customer/product pairs observed in order history, with customer name/country and product category/subcategory. |
| `enriched_orders` | Accepted order lines with year, customer and product attributes, and Profit rounded to two decimal places. |
| `profit_by_year_category_subcategory_customer` | Profit grouped by year, category, subcategory, customer ID, and customer name. |
| `profit_by_year`, `profit_by_year_category`, `profit_by_customer`, `profit_by_customer_year` | Four requested SQL summary tables. |
| `quality_rejected_orders`, `quality_dimension_issues` | Invalid order rows and ambiguous/missing dimension keys for review. |

## Source fields, assumptions, and data checks

- Customer source fields include `Customer ID`, `Customer Name`, and `Country`. Other fields such as email, phone, and address are preserved in `raw_customers` but not copied into enriched outputs.
- Orders fields: `Row ID`, `Order ID`, `Order Date`, `Ship Date`, `Ship Mode`, `Customer ID`, `Product ID`, `Quantity`, `Price`, `Discount`, `Profit`.
- Product fields: `Product ID`, `Category`, `Sub-Category`, `Product Name`, `State`, `Price per product`.
- `Orders.json` already supplies `Profit`; the pipeline uses that value because no alternate profit formula or cost definition was provided. It rounds each accepted order line to two decimal places before aggregation.
- Order dates use day/month/year (`d/M/yyyy`). `Row ID` is treated as the order-line key. Duplicate row IDs or records missing an order ID/date, customer/product ID, or parseable Profit are quarantined. Invalid optional quantity, price, discount, or ship date values remain null rather than dropping an otherwise valid profit line.
- Customer and product joins are left joins. Unmatched customer attributes become `Unknown` labels. Unmatched product category/subcategory values become `Unmapped`; the order line and its Profit remain in the master table and aggregates.
- The customer/product table contains pairs observed in sales, not a customer-by-product Cartesian product. Customer summaries group by both customer ID and name.
- The product dimension uses Product ID, Category, and Sub-Category. Product names and prices are not used because the source has repeated IDs with conflicting names/prices.

The supplied files contain 793 customers, 1,851 product rows (1,818 unique IDs), and 9,994 order lines. All order customer IDs match the customer file. Two hundred four order lines reference products absent from Products.csv; these remain under `Unmapped`. The repeated product IDs have consistent category/subcategory mappings, so the required product hierarchy remains usable.

## References

- [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition)
- [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations)
- [Unity Catalog Volume file access](https://docs.databricks.com/aws/en/volumes/volume-files)
