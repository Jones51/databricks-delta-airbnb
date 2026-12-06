# Inside Airbnb on Databricks: incremental loads with Delta Lake

Work in progress. Loads two Inside Airbnb London snapshots into Delta tables with PySpark, updates them with `MERGE` and calculates each listing's price change between snapshots.

## Run the tests

You need [uv](https://docs.astral.sh/uv/) and Java 17, on Linux, macOS or WSL2.

```bash
uv sync
uv run ruff check .
uv run pytest
```

On WSL2 with the repository under `/mnt/c`, keep the virtual environment on the Linux disk:

```bash
export UV_PROJECT_ENVIRONMENT=~/.venvs/databricks-delta-airbnb
```

Data: [Inside Airbnb](https://insideairbnb.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
