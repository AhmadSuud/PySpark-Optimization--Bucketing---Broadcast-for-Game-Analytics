from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, broadcast, desc
from pyspark import StorageLevel

def create_spark_job():
    spark = SparkSession.builder \
        .appName("Homework") \
        .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
        .config("spark.sql.bucketing.enabled", "true") \
        .enableHiveSupport() \
        .getOrCreate()

    try:
        # Buat database hw jika belum ada
        spark.sql("CREATE DATABASE IF NOT EXISTS hw")

        # Baca semua file CSV
        match_details_df = spark.read.csv("/home/iceberg/data/match_details.csv", header=True, inferSchema=True)
        matches_df = spark.read.csv("/home/iceberg/data/matches.csv", header=True, inferSchema=True)
        medals_matches_players_df = spark.read.csv("/home/iceberg/data/medals_matches_players.csv", header=True, inferSchema=True)
        medals_df = spark.read.csv("/home/iceberg/data/medals.csv", header=True, inferSchema=True)
        maps_df = spark.read.csv("/home/iceberg/data/maps.csv", header=True, inferSchema=True)

        # 1. Disable auto broadcast join
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

        # 2. Explicit broadcast join untuk medals dan maps
        medals_broadcast = broadcast(medals_df)
        maps_broadcast = broadcast(maps_df)

        # 3. True bucket join - tulis tabel-tabel dengan bucket dan baca kembali
        # HAPUS sortBy("match_id") karena menyebabkan kesalahan
        match_details_df.write.mode("overwrite").bucketBy(16, "match_id").saveAsTable("hw.match_details_b")
        matches_df.write.mode("overwrite").bucketBy(16, "match_id").saveAsTable("hw.matches_b")
        medals_matches_players_df.write.mode("overwrite").bucketBy(16, "match_id").saveAsTable("hw.medals_matches_players_b")

        # Baca kembali tabel-tabel yang sudah di-bucket
        md_b = spark.table("hw.match_details_b")
        m_b = spark.table("hw.matches_b")
        mmp_b = spark.table("hw.medals_matches_players_b")

        # Lakukan bucket join - gunakan hanya match_id untuk join kedua juga
        df1 = md_b.join(m_b, "match_id", "inner")
        # Penting: gunakan hanya "match_id" untuk memastikan bucket join tetap aktif
        df2 = df1.join(mmp_b, "match_id", "left")  
        df3 = df2.join(medals_broadcast, "medal_id", "left")

        # Cache df3 karena akan digunakan beberapa kali
        df3 = df3.persist(StorageLevel.MEMORY_AND_DISK)

        # 4. Agregasi - Kembalikan hanya hasil teratas untuk pertanyaan "which"

        # 4a. Player dengan rata-rata kills tertinggi
        top_kills = match_details_df.groupBy("player_gamertag") \
                                   .agg(avg("player_total_kills").alias("avg_kills")) \
                                   .orderBy(desc("avg_kills")) \
                                   .limit(1)  # Hanya ambil 1 teratas

        # 4b. Playlist yang paling banyak dimainkan
        most_played_playlist = matches_df.groupBy("playlist_id") \
                                        .count() \
                                        .orderBy(desc("count")) \
                                        .limit(1)  # Hanya ambil 1 teratas

        # 4c. Map yang paling banyak dimainkan
        most_played_map = matches_df.join(broadcast(maps_df), "mapid") \
                                   .groupBy("mapid", "name") \
                                   .count() \
                                   .orderBy(desc("count")) \
                                   .limit(1)  # Hanya ambil 1 teratas

        # 4d. Map dengan medali "Killing Spree" terbanyak
        killing_spree_medals = medals_df.filter(col("name") == "Killing Spree")
        # Hanya pilih kolom medal_id untuk menghindari konflik nama 'name' nanti
        killing_spree_medals_clean = killing_spree_medals.select("medal_id")

        map_killing_spree = mmp_b.join(killing_spree_medals_clean, "medal_id") \
                                 .join(matches_df, "match_id") \
                                 .join(broadcast(maps_df), "mapid") \
                                 .groupBy("mapid", "name") \
                                 .count() \
                                 .orderBy(desc("count")) \
                                 .limit(1)  # Hanya ambil 1 teratas

        # 5. Optimasi data size - buat 3 strategi partition berbeda
        output_path = "/home/iceberg/warehouse/output"
        
        # Strategi 1: Partition by playlist_id
        num_out_parts = 64
        df3.repartition(num_out_parts, "playlist_id").sortWithinPartitions("match_id") \
          .write.mode("overwrite").partitionBy("playlist_id").parquet(f"{output_path}/by_playlist")
        
        # Strategi 2: Partition by playlist_id dan mapid
        df3.repartition(num_out_parts, "playlist_id", "mapid").sortWithinPartitions("mapid", "match_id") \
          .write.mode("overwrite").partitionBy("playlist_id", "mapid").parquet(f"{output_path}/by_playlist_map")
        
        # Strategi 3: Coalesce dengan sort biasa
        df3.coalesce(64).sortWithinPartitions("match_id") \
          .write.mode("overwrite").parquet(f"{output_path}/coalesced_sorted")

        # Simpan hasil agregasi (hanya 1 baris untuk setiap pertanyaan "which")
        top_kills.write.mode("overwrite").parquet(f"{output_path}/top_kills")
        most_played_playlist.write.mode("overwrite").parquet(f"{output_path}/most_played_playlist")
        most_played_map.write.mode("overwrite").parquet(f"{output_path}/most_played_map")
        map_killing_spree.write.mode("overwrite").parquet(f"{output_path}/map_killing_spree")

        print("Spark job completed successfully.")
        print(f"Results saved to: {output_path}")

        # Analisis ukuran data (tambahan untuk memenuhi requirement analisis)
        import subprocess
        
        print("File size analysis:")
        for strategy in ["by_playlist", "by_playlist_map", "coalesced_sorted"]:
            try:
                result = subprocess.run(['hdfs', 'dfs', '-du', '-s', f"{output_path}/{strategy}"], 
                                      capture_output=True, text=True)
                if result.returncode == 0:
                    print(f"Strategy {strategy}: {result.stdout}")
                else:
                    print(f"Could not analyze size for {strategy}: {result.stderr}")
            except Exception as e:
                print(f"Could not analyze size for {strategy} due to error: {e}")

    except Exception as e:
        print(f"Error occurred: {str(e)}")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    create_spark_job()