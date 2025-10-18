import pandas as pd
import sqlite3
import boto3
from sqlalchemy import create_engine, text
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# --- KONFIGURASI ---
S3_ENDPOINT_URL = 'http://localstack:4566'
S3_BUCKET_RAW = 'coffee-dwh-raw'
DWH_CONN_STRING = 'postgresql+psycopg2://dwh_user:dwh_password@dwh-postgres:5432/coffee_dwh'
OLTP_DB_PATH = '/opt/airflow/data/coffeeshop_oltp.db'

# --- DEFAULT ARGS UNTUK DAG ---
default_args = {
   'owner': 'airflow',
   'depends_on_past': False,
   'start_date': datetime(2025, 10, 17),
   'retries': 1,
   'retry_delay': timedelta(minutes=1),
}

# --- FUNGSI-FUNGSI ETL ---

def clear_dwh_tables():
   """Membersihkan semua tabel di DWH sebelum memuat data baru."""
   print("=" * 60)
   print("STEP 1: CLEAR DWH TABLES")
   print("=" * 60)
   engine = create_engine(DWH_CONN_STRING)
   
   try:
      with engine.begin() as connection:
         print("🧹 Menjalankan TRUNCATE pada semua tabel...")
         
         # Disable foreign key checks sementara
         connection.execute(text("SET session_replication_role = 'replica';"))
         
         # Truncate semua tabel
         tables = ['fact_sales', 'dim_date', 'dim_product', 'dim_customer', 'dim_employee','dim_payment']
         for table in tables:
            print(f"   - Membersihkan tabel: {table}")
            connection.execute(text(f"TRUNCATE TABLE {table} RESTART IDENTITY CASCADE;"))
         
         # Enable kembali foreign key checks
         connection.execute(text("SET session_replication_role = 'origin';"))
         
      print("✅ Tabel DWH berhasil dibersihkan.\n")
      
   except Exception as e:
      print(f"❌ Error saat membersihkan tabel DWH: {e}")
      raise


def extract_oltp_to_s3_raw():
   """Membaca data dari SQLite OLTP dan mengunggahnya ke S3 Raw Layer sebagai CSV."""
   print("=" * 60)
   print("STEP 2: EXTRACT OLTP TO S3 RAW")
   print("=" * 60)
   
   conn = sqlite3.connect(OLTP_DB_PATH)
   s3_client = boto3.client('s3', endpoint_url=S3_ENDPOINT_URL)
   
   tables_to_extract = ['transaction', 'transaction_details', 'product', 'customer', 'employee']
   
   for table_name in tables_to_extract:
      print(f"📦 Mengekstrak tabel: {table_name}")
      df = pd.read_sql_query(f'SELECT * FROM "{table_name}"', conn)
      csv_buffer = df.to_csv(index=False)
      file_key = f"{table_name}.csv"  # KONSISTEN: tanpa subfolder
      s3_client.put_object(Bucket=S3_BUCKET_RAW, Key=file_key, Body=csv_buffer)
      print(f"   ✅ {len(df)} rows -> s3://{S3_BUCKET_RAW}/{file_key}")
   
   conn.close()
   print("✅ Ekstraksi selesai.\n")


def load_unknown_records():
   """
   Memuat record unknown/default untuk semua dimensi.
   Best practice untuk handle missing references.
   """
   print("=" * 60)
   print("STEP 3: LOAD UNKNOWN/DEFAULT RECORDS")
   print("=" * 60)
   
   engine = create_engine(DWH_CONN_STRING)
   
   with engine.begin() as conn:
      # --- Unknown Customer ---
      print("🔹 Checking Unknown Customer...")
      result = conn.execute(text("SELECT customer_key FROM dim_customer WHERE customer_key = -1"))
      if result.fetchone() is None:
         print("   ➕ Menambahkan Unknown Customer (customer_key = -1)")
         unknown_customer = pd.DataFrame([{
            'customer_key': -1,
            'customer_id': -1,
            'join_date': None,
            'customer_name': 'Unknown/Guest Customer',
            'customer_type': 'Guest'
         }])
         unknown_customer.to_sql('dim_customer', engine, if_exists='append', index=False)
         print("   ✅ Unknown Customer ditambahkan")
      else:
         print("   ℹ️  Unknown Customer sudah ada")
      
      # --- Unknown Employee ---
      print("🔹 Checking Unknown Employee...")
      result = conn.execute(text("SELECT employee_key FROM dim_employee WHERE employee_key = -1"))
      if result.fetchone() is None:
         print("   ➕ Menambahkan Unknown Employee (employee_key = -1)")
         unknown_employee = pd.DataFrame([{
            'employee_key': -1,
            'employee_id': -1,
            'first_name': 'Unknown',
            'last_name': 'Employee',
            'full_name': 'Unknown Employee',
            'role': 'N/A'
         }])
         unknown_employee.to_sql('dim_employee', engine, if_exists='append', index=False)
         print("   ✅ Unknown Employee ditambahkan")
      else:
         print("   ℹ️  Unknown Employee sudah ada")
      
      # --- Unknown Product ---
      print("🔹 Checking Unknown Product...")
      result = conn.execute(text("SELECT product_key FROM dim_product WHERE product_key = -1"))
      if result.fetchone() is None:
         print("   ➕ Menambahkan Unknown Product (product_key = -1)")
         unknown_product = pd.DataFrame([{
            'product_key': -1,
            'product_id': -1,
            'product_name': 'Unknown Product',
            'category': 'N/A',
            'variant_name': 'N/A'
         }])
         unknown_product.to_sql('dim_product', engine, if_exists='append', index=False)
         print("   ✅ Unknown Product ditambahkan")
      else:
         print("   ℹ️  Unknown Product sudah ada")
   
   print("✅ Default records selesai dimuat.\n")


def transform_and_load_dimensions():
   """Membaca data dari S3 Raw, mentransformasikannya, dan memuat ke tabel dimensi di DWH."""
   print("=" * 60)
   print("STEP 4: TRANSFORM & LOAD DIMENSIONS")
   print("=" * 60)
   
   s3_client = boto3.client('s3', endpoint_url=S3_ENDPOINT_URL)
   engine = create_engine(DWH_CONN_STRING)

   # ========================================
   # DIM_DATE
   # ========================================
   print("\n📅 Membuat Dimensi Tanggal...")
   obj = s3_client.get_object(Bucket=S3_BUCKET_RAW, Key='transaction.csv')
   df_trans = pd.read_csv(obj['Body'])
   df_trans['transaction_time'] = pd.to_datetime(df_trans['transaction_time'])
   unique_dates = df_trans['transaction_time'].dt.normalize().unique()
   
   df_date_source = pd.DataFrame(unique_dates, columns=['full_date'])
   
   if not df_date_source.empty:
      df_date_source['date_key'] = df_date_source['full_date'].dt.strftime('%Y%m%d').astype(int)
      df_date_source['day_of_week'] = df_date_source['full_date'].dt.dayofweek
      df_date_source['day_name'] = df_date_source['full_date'].dt.day_name()
      df_date_source['day_of_month'] = df_date_source['full_date'].dt.day
      df_date_source['month_number'] = df_date_source['full_date'].dt.month
      df_date_source['month_name'] = df_date_source['full_date'].dt.month_name()
      df_date_source['quarter'] = df_date_source['full_date'].dt.quarter
      df_date_source['year'] = df_date_source['full_date'].dt.year
      df_date_source['is_weekend'] = df_date_source['day_of_week'] >= 5
      
      # Check existing
      try:
         with engine.connect() as connection:
            result = connection.execute(text("SELECT date_key FROM dim_date"))
            existing_keys = {row[0] for row in result}
         print(f"   ℹ️  Ditemukan {len(existing_keys)} tanggal yang sudah ada")
      except Exception:
         existing_keys = set()
         print("   ℹ️  Tabel dim_date kosong")
      
      df_date_to_load = df_date_source[~df_date_source['date_key'].isin(existing_keys)].copy()
      
      if not df_date_to_load.empty:
         ordered_cols = ['date_key', 'full_date', 'day_of_week', 'day_name', 
                     'day_of_month', 'month_number', 'month_name', 'quarter', 
                     'year', 'is_weekend']
         df_date_to_load = df_date_to_load.reindex(columns=ordered_cols, fill_value=False)
         df_date_to_load.to_sql('dim_date', engine, if_exists='append', index=False)
         print(f"   ✅ Berhasil memuat {len(df_date_to_load)} tanggal baru")
      else:
         print("   ℹ️  Tidak ada tanggal baru untuk dimuat")
   else:
      print("   ⚠️  Tidak ada data transaksi sumber")

   # ========================================
   # DIM_PAYMENT
   # ========================================
   print("\n💳 Membuat Dimensi Pembayaran...")
   payment_methods = df_trans['payment_method'].unique()
   df_payment_source = pd.DataFrame(payment_methods, columns=['payment_method'])
   df_payment_source['payment_key'] = df_payment_source.index + 1
   df_payment_source['payment_type'] = df_payment_source['payment_method'].apply(
      lambda x: 'Cash' if x == 'Cash' else 'Digital'
   )
   
   try:
      with engine.connect() as connection:
         result = connection.execute(text("SELECT payment_key FROM dim_payment"))
         existing_keys = {row[0] for row in result}
      print(f"   ℹ️  Ditemukan {len(existing_keys)} metode pembayaran yang sudah ada")
   except Exception:
      existing_keys = set()
      print("   ℹ️  Tabel dim_payment kosong")
   
   df_payment_to_load = df_payment_source[~df_payment_source['payment_key'].isin(existing_keys)].copy()
   
   if not df_payment_to_load.empty:
      df_payment_to_load.to_sql('dim_payment', engine, if_exists='append', index=False)
      print(f"   ✅ Berhasil memuat {len(df_payment_to_load)} metode pembayaran baru")
   else:
      print("   ℹ️  Tidak ada metode pembayaran baru")

   # ========================================
   # DIM_PRODUCT
   # ========================================
   print("\n☕ Membuat Dimensi Produk...")
   obj = s3_client.get_object(Bucket=S3_BUCKET_RAW, Key='product.csv')
   df_product_source = pd.read_csv(obj['Body'])
   
   dim_product = df_product_source.rename(columns={'product_id': 'product_key'})
   dim_product['product_id'] = dim_product['product_key']
   dim_product['variant_name'] = 'Standard'
   
   final_product_columns = ['product_key', 'product_id', 'product_name', 'category', 'variant_name']
   dim_product_final = dim_product.reindex(columns=final_product_columns)
   
   try:
      with engine.connect() as connection:
         result = connection.execute(text("SELECT product_key FROM dim_product WHERE product_key != -1"))
         existing_keys = {row[0] for row in result}
      print(f"   ℹ️  Ditemukan {len(existing_keys)} produk yang sudah ada")
   except Exception:
      existing_keys = set()
      print("   ℹ️  Tabel dim_product kosong")
   
   dim_product_to_load = dim_product_final[~dim_product_final['product_key'].isin(existing_keys)].copy()
   
   if not dim_product_to_load.empty:
      dim_product_to_load.to_sql('dim_product', engine, if_exists='append', index=False)
      print(f"   ✅ Berhasil memuat {len(dim_product_to_load)} produk baru")
   else:
      print("   ℹ️  Tidak ada produk baru")

   # ========================================
   # DIM_CUSTOMER (FIXED - TANPA DUPLIKASI)
   # ========================================
   print("\n👥 Membuat Dimensi Customer...")
   obj = s3_client.get_object(Bucket=S3_BUCKET_RAW, Key='customer.csv')
   df_customer_source = pd.read_csv(obj['Body'])
   
   df_customer_source['customer_name'] = (
      df_customer_source['first_name'] + ' ' + df_customer_source['last_name'].fillna('')
   )
   
   dim_customer = df_customer_source.rename(columns={'customer_id': 'customer_key'})
   dim_customer['customer_id'] = dim_customer['customer_key']
   dim_customer['customer_type'] = 'Regular'
   
   final_customer_columns = ['customer_key', 'customer_id', 'join_date', 'customer_name', 'customer_type']
   dim_customer_final = dim_customer.reindex(columns=final_customer_columns)
   
   try:
      with engine.connect() as connection:
         result = connection.execute(text("SELECT customer_key FROM dim_customer WHERE customer_key != -1"))
         existing_keys = {row[0] for row in result}
      print(f"   ℹ️  Ditemukan {len(existing_keys)} customer yang sudah ada")
   except Exception:
      existing_keys = set()
      print("   ℹ️  Tabel dim_customer kosong")
   
   dim_customer_to_load = dim_customer_final[~dim_customer_final['customer_key'].isin(existing_keys)].copy()
   
   if not dim_customer_to_load.empty:
      dim_customer_to_load.to_sql('dim_customer', engine, if_exists='append', index=False)
      print(f"   ✅ Berhasil memuat {len(dim_customer_to_load)} customer baru")
   else:
      print("   ℹ️  Tidak ada customer baru")

   # ========================================
   # DIM_EMPLOYEE
   # ========================================
   print("\n👔 Membuat Dimensi Karyawan...")
   obj = s3_client.get_object(Bucket=S3_BUCKET_RAW, Key='employee.csv')
   df_employee_source = pd.read_csv(obj['Body'])
   
   df_employee_source['full_name'] = (
      df_employee_source['first_name'] + ' ' + df_employee_source['last_name'].fillna('')
   )
   
   dim_employee = df_employee_source.rename(columns={'employee_id': 'employee_key'})
   dim_employee['employee_id'] = dim_employee['employee_key']
   
   final_employee_columns = ['employee_key', 'employee_id', 'first_name', 'last_name', 'full_name', 'role']
   dim_employee_final = dim_employee.reindex(columns=final_employee_columns)
   
   try:
      with engine.connect() as connection:
         result = connection.execute(text("SELECT employee_key FROM dim_employee WHERE employee_key != -1"))
         existing_keys = {row[0] for row in result}
      print(f"   ℹ️  Ditemukan {len(existing_keys)} karyawan yang sudah ada")
   except Exception:
      existing_keys = set()
      print("   ℹ️  Tabel dim_employee kosong")
   
   dim_employee_to_load = dim_employee_final[~dim_employee_final['employee_key'].isin(existing_keys)].copy()
   
   if not dim_employee_to_load.empty:
      dim_employee_to_load.to_sql('dim_employee', engine, if_exists='append', index=False)
      print(f"   ✅ Berhasil memuat {len(dim_employee_to_load)} karyawan baru")
   else:
      print("   ℹ️  Tidak ada karyawan baru")
   
   print("\n✅ Load Dimensi selesai.\n")


def transform_and_load_fact_sales():
   """Membangun tabel fakta dari data di S3 Raw dan memuatnya ke DWH."""
   print("=" * 60)
   print("STEP 5: TRANSFORM & LOAD FACT SALES")
   print("=" * 60)
   
   s3_client = boto3.client('s3', endpoint_url=S3_ENDPOINT_URL)
   engine = create_engine(DWH_CONN_STRING)

   # Baca data transaksi dari S3
   print("📥 Membaca data dari S3...")
   obj = s3_client.get_object(Bucket=S3_BUCKET_RAW, Key='transaction.csv')
   df_trans = pd.read_csv(obj['Body'])
   obj = s3_client.get_object(Bucket=S3_BUCKET_RAW, Key='transaction_details.csv')
   df_details = pd.read_csv(obj['Body'])
   print(f"   - Transactions: {len(df_trans)} rows")
   print(f"   - Transaction Details: {len(df_details)} rows")

   # Baca tabel dimensi dari DWH untuk lookup key
   print("\n🔍 Membaca dimensi untuk lookup keys...")
   dim_date = pd.read_sql("SELECT date_key, full_date FROM dim_date", engine)
   dim_payment = pd.read_sql("SELECT payment_key, payment_method FROM dim_payment", engine)
   
   # Pastikan tipe data sama
   dim_date['full_date'] = pd.to_datetime(dim_date['full_date'])

   # Merge transaction dan details
   print("\n🔗 Merging transaction data...")
   df_fact = pd.merge(df_details, df_trans, on='transaction_id')
   df_fact['transaction_time'] = pd.to_datetime(df_fact['transaction_time'])
   df_fact['full_date'] = df_fact['transaction_time'].dt.normalize()

   # Lookup foreign keys
   print("🔑 Looking up dimension keys...")
   df_fact = pd.merge(df_fact, dim_date, on='full_date', how='left')
   df_fact = pd.merge(df_fact, dim_payment, on='payment_method', how='left')

   # Hitung metrik
   print("📊 Calculating metrics...")
   df_fact['line_item_amount'] = df_fact['quantity'] * df_fact['price_at_transaction']
   df_fact['total_discount_amount'] = 0.0

   # Rename kolom
   df_fact = df_fact.rename(columns={
      'transaction_detail_id': 'transaction_key',
      'product_id': 'product_key',
      'customer_id': 'customer_key',
      'employee_id': 'employee_key',
      'quantity': 'quantity_sold',
      'price_at_transaction': 'unit_price_at_sale'
   })

   # Handle NULL foreign keys - CRITICAL!
   print("\n🛡️  Handling NULL foreign keys...")
   null_customers_before = df_fact['customer_key'].isna().sum()
   null_employees_before = df_fact['employee_key'].isna().sum()
   null_products_before = df_fact['product_key'].isna().sum()
   
   df_fact['customer_key'] = df_fact['customer_key'].fillna(-1).astype(int)
   df_fact['employee_key'] = df_fact['employee_key'].fillna(-1).astype(int)
   df_fact['product_key'] = df_fact['product_key'].fillna(-1).astype(int)
   
   print(f"   - NULL Customers replaced: {null_customers_before} → Unknown (-1)")
   print(f"   - NULL Employees replaced: {null_employees_before} → Unknown (-1)")
   print(f"   - NULL Products replaced: {null_products_before} → Unknown (-1)")

   # Final columns
   final_columns = [
      'transaction_key', 'date_key', 'product_key', 'customer_key', 
      'employee_key', 'payment_key', 'transaction_id', 'quantity_sold', 
      'unit_price_at_sale', 'line_item_amount', 'total_discount_amount'
   ]
   
   fact_sales_final = df_fact.reindex(columns=final_columns)

   # Validasi final
   print("\n✅ Final validation:")
   print(f"   - Total rows to load: {len(fact_sales_final)}")
   print(f"   - NULL check customer_key: {fact_sales_final['customer_key'].isna().sum()}")
   print(f"   - NULL check employee_key: {fact_sales_final['employee_key'].isna().sum()}")
   print(f"   - NULL check product_key: {fact_sales_final['product_key'].isna().sum()}")
   print(f"   - NULL check date_key: {fact_sales_final['date_key'].isna().sum()}")
   
   # Load ke database
   print("\n💾 Loading to fact_sales table...")
   fact_sales_final.to_sql('fact_sales', engine, if_exists='append', index=False)
   print(f"✅ Berhasil memuat {len(fact_sales_final)} baris ke tabel fakta.\n")

# --- DEFINISI DAG ---
with DAG(
   'coffee_dwh_etl_pipeline_v2_fixed',
   default_args=default_args,
   description='Pipeline ETL Coffee Shop DWH - Fixed & Complete',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
   catchup=False,
   tags=['coffee_shop', 'dwh', 'production'],
) as dag:
   
   clear_tables_task = PythonOperator(
      task_id='clear_dwh_tables', 
      python_callable=clear_dwh_tables
   )
   
   extract_task = PythonOperator(
      task_id='extract_oltp_to_s3_raw', 
      python_callable=extract_oltp_to_s3_raw
   )
   
   load_unknown_task = PythonOperator(
      task_id='load_unknown_records',
      python_callable=load_unknown_records
   )
   
   transform_load_dims_task = PythonOperator(
      task_id='transform_and_load_dimensions', 
      python_callable=transform_and_load_dimensions
   )
   
   transform_load_fact_task = PythonOperator(
      task_id='transform_and_load_fact_sales', 
      python_callable=transform_and_load_fact_sales
   )

   # Task dependencies dengan unknown records
   clear_tables_task >> extract_task >> load_unknown_task >> transform_load_dims_task >> transform_load_fact_task