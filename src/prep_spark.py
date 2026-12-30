"""Le meme traitement que prep_pandas, ecrit avec l'API DataFrame de Spark."""
from pyspark.sql import SparkSession, Window, functions as F
from common import *

SCHEMA = """uid string, src_ip string, src_port int, dst_ip string, dst_port int, proto string, service string,
 duration double, src_bytes double, dst_bytes double, conn_state string, missed_bytes bigint, history string,
 src_pkts bigint, src_ip_bytes bigint, dst_pkts bigint, dst_ip_bytes bigint, ip_proto int, http_trans_depth int,
 attack_category string, attack_type string, files_total_bytes double, is_GET_mthd int, http_status_error int,
 is_file_transfered int, traffic_type int"""


def session(nom, master=SPARK_MASTER, **conf):
    b = SparkSession.builder.appName(nom).master(master)
    base = {"spark.sql.shuffle.partitions": "8", "spark.driver.memory": "3g", "spark.executor.memory": "1500m",
            "spark.sql.execution.arrow.pyspark.enabled": "true", "spark.ui.showConsoleProgress": "false"}
    for k, v in {**base, **conf}.items():
        b = b.config(k, v)
    s = b.getOrCreate(); s.sparkContext.setLogLevel("ERROR")
    return s


def charger(spark, chemin=BRUT):
    return spark.read.csv(str(chemin), header=True, schema=SCHEMA)


def nettoyer(df):
    ordre = df.columns
    df = df.where(F.col("src_ip").isin(list(ABONNES)))
    df = df.groupBy("uid").agg(*[F.max(c).alias(c) for c in ordre if c != "uid"]).select(ordre)
    df = df.groupBy([c for c in ordre if c != "uid"]).agg(F.min("uid").alias("uid")).select(ordre)
    m = F.create_map(*[F.lit(x) for kv in ABONNES.items() for x in kv])
    return (df.withColumn("fond", (F.col("attack_category") != "benign") & (F.col("dst_ip") != VICTIME))
              .withColumn("utilisateur", m[F.col("src_ip")]))


def features(df):
    un = F.lit(1)
    h = F.when(F.col("history") != "-", F.col("history")).otherwise("")
    cols = {"log_" + c: F.log1p(F.col(c)) for c in VOLUMES}
    cols |= {
        "octets_par_pkt_src": F.col("src_ip_bytes") / F.greatest("src_pkts", un),
        "octets_par_pkt_dst": F.col("dst_ip_bytes") / F.greatest("dst_pkts", un),
        "ratio_pkts": F.col("src_pkts") / F.greatest(F.col("src_pkts") + F.col("dst_pkts"), un),
        "hist_len": F.length(h),
        "service": F.when(F.col("service") == "-", "inconnu").otherwise(F.regexp_replace("service", ",", "_")),
        "classe_port": F.when(F.col("dst_port") < 1024, "systeme").when(F.col("dst_port") < 49152, "enregistre")
                        .otherwise("dynamique"),
        "part": (F.crc32(F.concat_ws("-", "src_port", "dst_port", "proto")) % 100).cast("int")}
    cols |= {"hist_" + l + ("_dst" if l.islower() else ""): h.contains(l).cast("int") for l in LETTRES}
    return df.withColumns(cols)


def jeux(df):
    rang = F.row_number().over(Window.partitionBy(CLE_VECTEUR).orderBy("uid"))
    ok = df.where(~F.col("fond")).withColumn("rang", rang).where("rang = 1").drop("rang")
    p = F.col("part")
    return ok.where(p < 60), ok.where((p >= 60) & (p < 80)), ok.where(p >= 80)
