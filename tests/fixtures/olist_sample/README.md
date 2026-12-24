# Olist sample (about 1% of customers) for CI

A small, self-consistent slice of the **Brazilian E-Commerce Public Dataset by Olist**,
used by GitHub Actions (`make ci-build`) to run the whole pipeline at fixture scale:
generators, Postgres load, helpdesk API, Spark, DuckDB RAW and `dbt build`.

- **Source:** Olist, [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle).
- **License:** [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/).
  These files are a subset of the original and are shared under the same license, for
  non-commercial use, with attribution to Olist.
- **Changes from the original:** rows were selected and nothing else. Each kept record is
  copied byte for byte.

How the rows were chosen ([scripts/make_ci_sample.py](../../../scripts/make_ci_sample.py)):
customers whose `sha256(customer_unique_id)` falls in the first 1%, all of their orders and
those orders' items, payments and reviews, the products and sellers those items reference,
up to 5 geolocation rows per zip prefix used by those customers and sellers, and the whole
category translation table.

The full dataset is not in this repository. To run the project on all of it, download
the 9 CSVs from Kaggle into `data/olist/` (see the main README).
