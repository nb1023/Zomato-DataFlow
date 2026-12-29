
import snowflake.connector
from getpass import getpass
from pathlib import Path

# 1. Snowflake connection details
account = input("Snowflake account identifier: ")
user = input("Snowflake username: ")
password = getpass("Snowflake password: ")

# 2. Connect to Snowflake
conn = snowflake.connector.connect(
    account=account,
    user=user,
    password=password,
    warehouse="ZOMATO_WH",
    database="ZOMATO",
    schema="RAW",
    role="ACCOUNTADMIN"
)

cursor = conn.cursor()

# 3. Dataset folder
DATA_FOLDER = Path(r"D:\Interview Prep\Zomato-AI Data eng project\data")

# 4. CSV files and stage folders
files = {
    "restaurant.csv": "restaurants",
    "users.csv": "users",
    "menu.csv": "menu",
    "orders.csv": "orders",
    "order_items.csv": "order_items",
    "reviews.csv": "reviews"
}

try:
    for filename, folder in files.items():

        file_path = DATA_FOLDER / filename

        if not file_path.exists():
            print(f"File not found: {file_path}")
            continue

        print(f"\nUploading {filename}...")

        sql = f"""
        PUT 'file://{file_path.as_posix()}'
        @ZOMATO.RAW.ZOMATO_RAW_STAGE/{folder}/
        AUTO_COMPRESS=TRUE
        OVERWRITE=TRUE
        """

        cursor.execute(sql)

        for result in cursor.fetchall():
            print(result)

    print("\nAll available files processed!")

finally:
    cursor.close()
    conn.close()
