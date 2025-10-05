import pandas as pd
import psycopg2
from io import StringIO
from contextlib import contextmanager

# Import configuration from config.py
from config import DB_CONFIG, JOURNAL_FILE, ACCOUNTS_FILE


# ============================================
# SQL QUERIES
# ============================================

# Table Creation Queries
SQL_CREATE_T_TRX = """
    DROP TABLE IF EXISTS t_trx CASCADE;
    CREATE TABLE t_trx (
        transaction_id VARCHAR(50),
        transaction_dt DATE,
        account_no VARCHAR(50),
        transaction_amt DECIMAL(18, 2)
    );
"""

SQL_CREATE_T_ACCOUNT = """
    DROP TABLE IF EXISTS t_account CASCADE;
    CREATE TABLE t_account (
        account_no VARCHAR(50) PRIMARY KEY,
        account_desc VARCHAR(255)
    );
"""

# Transformation Query
SQL_TRANSFORM_RECORDS = """
    DROP TABLE IF EXISTS t_transformed_entries;

    CREATE TABLE t_transformed_entries AS
    SELECT
        A.transaction_id,
        A.transaction_dt,
        A.account_no,
        B.account_desc,
        SUM(CASE WHEN transaction_amt > 0 THEN transaction_amt ELSE 0 END) AS debit_amt,
        SUM(CASE WHEN transaction_amt < 0 THEN ABS(transaction_amt) ELSE 0 END) AS credit_amt,
        CASE
            WHEN EXTRACT(YEAR FROM A.transaction_dt) = 2024 AND B.account_desc IS NOT NULL
            THEN TRUE ELSE FALSE
        END AS is_valid_transaction_ind
    FROM t_trx A
    LEFT JOIN t_account B
        ON A.account_no = B.account_no
    GROUP BY 
        A.transaction_id, A.transaction_dt, A.account_no, B.account_desc;
"""

# Quality Check Query
SQL_QUALITY_CHECK = """
    SELECT
        CAST(SUM(CASE WHEN is_valid_transaction_ind = FALSE THEN 1 ELSE 0 END) AS NUMERIC) * 100 / COUNT(*)
    FROM t_transformed_entries;
"""

# Balance Validation Queries
SQL_VALIDATE_AND_DELETE = """
    DROP TABLE IF EXISTS no_validate_data_final;
    CREATE TABLE no_validate_data_final AS
    SELECT
        transaction_id,
        SUM(debit_amt) AS debit_amt,
        SUM(credit_amt) AS credit_amt,
        SUM(debit_amt) - SUM(credit_amt) AS balance
    FROM t_transformed_entries
    GROUP BY transaction_id
    HAVING SUM(debit_amt) <> SUM(credit_amt);

    DELETE
    FROM t_transformed_entries
    WHERE transaction_id IN (SELECT transaction_id FROM no_validate_data_final);
"""

SQL_COUNT_UNBALANCED = """
    SELECT COUNT(transaction_id) FROM no_validate_data_final;
"""

SQL_TOP_10_UNBALANCED = """
    SELECT transaction_id, balance 
    FROM no_validate_data_final 
    ORDER BY balance DESC 
    LIMIT 10;
"""

# Report Query
SQL_ACCOUNT_SUMMARY = """
    WITH SALDO AS(
    SELECT 
        account_desc,
        SUM(debit_amt) - SUM(credit_amt) AS balance
    FROM t_transformed_entries
    WHERE is_valid_transaction_ind = TRUE 
    GROUP BY account_desc)
    SELECT *
    FROM SALDO
    ORDER BY balance DESC;
"""


# ============================================
# DATABASE CONNECTION UTILITIES
# ============================================

def get_db_connection():
    """Establishes and returns a DB connection."""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        return conn
    except Exception as e:
        print(f"Error, I can't connect to the DB: {e}")
        raise


@contextmanager
def db_connection():
    """
    Context manager for database connections.
    Automatically handles commit/rollback and connection closing.
    """
    conn = get_db_connection()
    try:
        yield conn
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f"Transaction rolled back due to error: {e}")
        raise
    finally:
        conn.close()


# ============================================
# DATA LOADING HELPER FUNCTIONS
# ============================================

def _read_csv_files():
    """Read CSV files and return DataFrames."""
    try:
        trx_df = pd.read_csv(JOURNAL_FILE)
        account_df = pd.read_csv(ACCOUNTS_FILE)
        return trx_df, account_df
    except FileNotFoundError as e:
        print(f"Error: CSV file not found. Ensure files are in the 'data/' folder. {e}")
        raise


def _prepare_dataframes(trx_df, account_df):
    """Rename DataFrame columns to match database schema."""
    trx_df.rename(columns={
        'transaction_id': 'TRANSACTION_ID',
        'transaction_date': 'TRANSACTION_DT',
        'account_number': 'ACCOUNT_NO',
        'amount': 'TRANSACTION_AMT'
    }, inplace=True)
    
    account_df.rename(columns={
        'account_number': 'ACCOUNT_NO',
        'account_name': 'ACCOUNT_DESC'
    }, inplace=True)
    
    return trx_df, account_df


def _load_accounts_to_db(conn, account_df):
    """Load account data into t_account table."""
    buffer = StringIO()
    account_df[['ACCOUNT_NO', 'ACCOUNT_DESC']].to_csv(buffer, index=False, header=False)
    buffer.seek(0)
    
    with conn.cursor() as cur:
        cur.copy_from(
            file=buffer,
            table='t_account',
            sep=',',
            columns=('account_no', 'account_desc')
        )
    print(f"Loaded {len(account_df)} accounts.")


def _load_transactions_to_db(conn, trx_df):
    """Load transaction data into t_trx table."""
    # Transform dates to proper format
    trx_df['TRANSACTION_DT'] = pd.to_datetime(trx_df['TRANSACTION_DT']).dt.strftime('%Y-%m-%d')
    
    buffer = StringIO()
    trx_df[['TRANSACTION_ID', 'TRANSACTION_DT', 'ACCOUNT_NO', 'TRANSACTION_AMT']].to_csv(
        buffer, index=False, header=False
    )
    buffer.seek(0)
    
    with conn.cursor() as cur:
        cur.copy_from(
            file=buffer,
            table='t_trx',
            sep=',',
            columns=('transaction_id', 'transaction_dt', 'account_no', 'transaction_amt')
        )
    print(f"Loaded {len(trx_df)} transactions.")


# ============================================
# ETL FUNCTIONS
# ============================================

def create_tables():
    """Creates the t_trx and t_account tables in the database."""
    print("1. Creating table structures...")
    with db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(SQL_CREATE_T_TRX)
            cur.execute(SQL_CREATE_T_ACCOUNT)
    print("Tables t_trx and t_account created and committed.")


def load_data():
    """Loads data from CSV files into the database."""
    # Step 1: Read CSV files
    trx_df, account_df = _read_csv_files()
    
    # Step 2: Prepare DataFrames (rename columns)
    trx_df, account_df = _prepare_dataframes(trx_df, account_df)
    
    # Step 3: Load to database
    with db_connection() as conn:
        _load_accounts_to_db(conn, account_df)
        _load_transactions_to_db(conn, trx_df)
    
    print("Data loading completed successfully.")


def transform_records(ti=None, **kwargs):
    """
    Executes the transformation query and applies quality validation (>5% invalid).
    """
    with db_connection() as conn:
        # Transformation query execution
        with conn.cursor() as cur:
            cur.execute(SQL_TRANSFORM_RECORDS)
        print("Records successfully transformed into table t_transformed_entries.")

        # Data Quality Logic (Fails if > 5%)
        with conn.cursor() as cur:
            cur.execute(SQL_QUALITY_CHECK)
            invalid_percentage = float(cur.fetchone()[0]) 

        print(f"Percentage of invalid transactions (Date/Account): {invalid_percentage:.2f}%")

        if invalid_percentage > 5.0:
            raise Exception(f"QUALITY ALERT! The percentage of invalid transactions ({invalid_percentage:.2f}%) exceeds the 5% threshold.")

        print("Quality control passed.")
        if ti:
            ti.xcom_push(key='invalid_percentage', value=invalid_percentage)
        return invalid_percentage


def validate_balances(ti=None, **kwargs):
    """
    Validates transaction balances and removes unbalanced entries.
    """
    with db_connection() as conn:
        with conn.cursor() as cur:
            # Execute the block that modifies the DB (CREATE/DELETE)
            cur.execute(SQL_VALIDATE_AND_DELETE)
            
            # Execute the count (SELECT)
            cur.execute(SQL_COUNT_UNBALANCED)
            non_quadrant_count = cur.fetchone()[0]

            # Execute the Top 10 (SELECT)
            cur.execute(SQL_TOP_10_UNBALANCED)
            invalid_trx_results = cur.fetchall()

        print(f"Identified and deleted {non_quadrant_count} unbalanced transactions from the migration set.")
        
        if ti:
            ti.xcom_push(key='non_quadrant_count', value=non_quadrant_count)
            ti.xcom_push(key='invalid_trx_results', value=invalid_trx_results)
        
        # Returns count and Top 10 list for local testing
        return non_quadrant_count, invalid_trx_results


def generate_report(ti=None, local_non_quadrant_count=None, local_invalid_trx_results=None, **kwargs):
    """
    Generates the migration report with account summaries and unbalanced transactions.
    """
    report_file_path = "migration_report.txt" 
    
    # Retrieve data from previous steps
    non_quadrant_count = 0
    invalid_trx_results = []
    
    if ti:
        non_quadrant_count = ti.xcom_pull(task_ids='validate_balances', key='non_quadrant_count')
        invalid_trx_results = ti.xcom_pull(task_ids='validate_balances', key='invalid_trx_results')
    
    elif local_non_quadrant_count is not None and local_invalid_trx_results is not None:
        non_quadrant_count = local_non_quadrant_count
        invalid_trx_results = local_invalid_trx_results

    if not non_quadrant_count or not invalid_trx_results:
        non_quadrant_count = 0 
        invalid_trx_results = [('N/A', 0.0)] 

    with db_connection() as conn:
        # Query for account summary (only valid transactions)
        with conn.cursor() as cur:
            cur.execute(SQL_ACCOUNT_SUMMARY)
            summary_results = cur.fetchall()

    # Generate the text file
    with open(report_file_path, 'w') as f:
        f.write("FINANCIAL MIGRATION REPORT (Rappi)\n\n")

        # Account Summary
        f.write(f"1. Account Summary (Valid Transactions Only)\n")
        f.write("--------------------------------------------------\n")
        f.write("{:<30} {:>15}\n".format("Account", "Final Balance"))
        for account, balance in summary_results:
            f.write("{:<30} {:>15.2f}\n".format(account, float(balance)))
        f.write("\n")

        non_quadrant_count_int = int(non_quadrant_count) if non_quadrant_count is not None else 0
        
        # Unbalanced Transactions (Top 10)
        f.write(f"2. Transactions with Unbalanced Ledger (Top 10)\n")
        f.write(f"(Total unbalanced transactions: {non_quadrant_count_int})\n")
        f.write("(These were excluded from the migration)\n")
        f.write("--------------------------------------------------\n")
        f.write("{:<30} {:>15}\n".format("Transaction ID", "Discrepancy"))
       
        for trx_id, balance in invalid_trx_results:
            f.write("{:<30} {:>15.2f}\n".format(trx_id, float(balance)))
        
    print(f"Report generated successfully in: {report_file_path}")
    return report_file_path