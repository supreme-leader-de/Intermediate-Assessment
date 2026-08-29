import logging
import pandas as pd

from writer import DataWriter


logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | "
        "%(levelname)s | "
        "%(name)s | "
        "%(message)s"
    )
)


df = pd.read_csv(
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/raw/customers.csv"
)


writer = DataWriter(
    compression="snappy"
)


output_file = writer.write_bronze(
    df=df,
    output_path=(
        "/home/puru-khedre/Desktop/"
        "Intermediate-Assessment/"
        "data/bronze"
    ),
    dataset_name="customers"
)


print(f"Output: {output_file}")