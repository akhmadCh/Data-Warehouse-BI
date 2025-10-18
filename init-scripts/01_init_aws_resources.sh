echo ">>> Menginisialisasi resource AWS di LocalStack..."

# Tunggu LocalStack siap
until aws --endpoint-url=http://localhost:4566 s3 ls &> /dev/null; do
   >&2 echo "S3 is unavailable - sleeping"
   sleep 1
done

# Buat S3 Buckets
echo ">>> Membuat S3 Buckets..."
aws --endpoint-url=http://localhost:4566 s3 mb s3://coffee-dwh-raw
aws --endpoint-url=http://localhost:4566 s3 mb s3://coffee-dwh-processed

echo ">>> Inisialisasi Selesai."