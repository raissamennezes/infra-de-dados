#!/bin/bash
# Criar estrutura de diretórios para configuração do Trino

mkdir -p config/trino/catalog

# config/trino/config.properties
cat > config/trino/config.properties <<EOF
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
discovery.uri=http://localhost:8080
EOF

# config/trino/jvm.config
cat > config/trino/jvm.config <<EOF
-server
-Xmx2G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-XX:+HeapDumpOnOutOfMemoryError
-XX:-OmitStackTraceInFastThrow
-XX:ReservedCodeCacheSize=512M
-XX:PerMethodRecompilationCutoff=10000
-XX:PerBytecodeRecompilationCutoff=10000
-Djdk.attach.allowAttachSelf=true
-Djdk.nio.maxCachedBufferSize=2000000
EOF

# config/trino/node.properties
cat > config/trino/node.properties <<EOF
node.environment=production
node.id=trino-poc-node
node.data-dir=/data/trino
EOF

# Catálogo PostgreSQL
cat > config/trino/catalog/postgresql.properties <<EOF
connector.name=postgresql
connection-url=jdbc:postgresql://postgres:5432/transacional
connection-user=postgres
connection-password=postgres123
EOF

# Catálogo SQL Server
cat > config/trino/catalog/sqlserver.properties <<EOF
connector.name=sqlserver
connection-url=jdbc:sqlserver://sqlserver:1433;database=master;encrypt=false
connection-user=sa
connection-password=SqlServer2024!
EOF

# Catálogo MongoDB
cat > config/trino/catalog/mongodb.properties <<EOF
connector.name=mongodb
mongodb.connection-url=mongodb://admin:mongo123@mongodb:27017
EOF

# Catálogo MinIO (S3 Compatible)
cat > config/trino/catalog/minio.properties <<EOF
connector.name=hive
hive.metastore=file
hive.metastore.catalog.dir=/tmp/hive-metastore
hive.s3.endpoint=http://minio:9000
hive.s3.path-style-access=true
hive.s3.aws-access-key=minioadmin
hive.s3.aws-secret-key=minioadmin123
hive.non-managed-table-writes-enabled=true
hive.storage-format=PARQUET
EOF

# Catálogo Delta Lake (para MinIO)
cat > config/trino/catalog/delta.properties <<EOF
connector.name=delta_lake
hive.metastore=file
hive.metastore.catalog.dir=/tmp/delta-metastore
hive.s3.endpoint=http://minio:9000
hive.s3.path-style-access=true
hive.s3.aws-access-key=minioadmin
hive.s3.aws-secret-key=minioadmin123
delta.enable-non-concurrent-writes=true
EOF

echo "✅ Configurações do Trino criadas em config/trino/"