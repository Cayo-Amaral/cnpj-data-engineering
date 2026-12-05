from pyspark.sql.types import StructType, StructField, StringType

partners_schema = StructType([
    StructField("cnpj_basico", StringType(), True),
    StructField("identificador_socio", StringType(), True),
    StructField("nome_socio", StringType(), True),
    StructField("cnpj_cpf_socio", StringType(), True),
    StructField("qualificacao_socio", StringType(), True),
    StructField("data_entrada_sociedade", StringType(), True),
    StructField("pais", StringType(), True),
    StructField("representante_legal", StringType(), True),
    StructField("nome_representante", StringType(), True),
    StructField("qualificacao_representante_legal", StringType(), True),
    StructField("faixa_etaria", StringType(), True)
])
