# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init()

DA.conclude_setup()

# COMMAND ----------

def print_sql(rows, sql):
    html = f"<textarea style=\"width:100%\" rows={rows}> \n{sql.strip()}</textarea>"
    displayHTML(html)

# COMMAND ----------

def _generate_config():
    schema = f"{DA.catalog_name}.{DA.schema_name}"
    print_sql(33, f"""
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.user_ping 
(user_id STRING, ping INTEGER, time TIMESTAMP); 

CREATE OR REPLACE TABLE {schema}.user_ids (user_id STRING);

INSERT INTO {schema}.user_ids VALUES
('potato_luver'),
('beanbag_lyfe'),
('default_username'),
('the_king'),
('n00b'),
('frodo'),
('data_the_kid'),
('el_matador'),
('the_wiz');

CREATE OR REPLACE FUNCTION {schema}.get_ping()
    RETURNS INT
    RETURN int(rand() * 250);
    
CREATE OR REPLACE FUNCTION {schema}.is_active()
    RETURNS BOOLEAN
    RETURN CASE 
        WHEN rand() > .25 THEN true
        ELSE false
        END;
""")
    
DA.generate_config = _generate_config    

# COMMAND ----------

def _generate_load():
    schema = f"{DA.catalog_name}.{DA.schema_name}"
    print_sql(12, f"""
INSERT INTO {schema}.user_ping
SELECT *, 
  {schema}.get_ping() ping, 
  current_timestamp() time
FROM {schema}.user_ids
WHERE {schema}.is_active()=true;

SELECT * FROM {schema}.user_ping;
""")

DA.generate_load = _generate_load

# COMMAND ----------

def _generate_user_counts():
    schema = f"{DA.catalog_name}.{DA.schema_name}"
    print_sql(10, f"""
SELECT user_id, count(*) total_records
FROM {schema}.user_ping
GROUP BY user_id
ORDER BY 
  total_records DESC,
  user_id ASC;
""")

DA.generate_user_counts = _generate_user_counts

# COMMAND ----------

def _generate_avg_ping():
    schema = f"{DA.catalog_name}.{DA.schema_name}"
    print_sql(10, f"""
SELECT user_id, window.end end_time, mean(ping) avg_ping
FROM {schema}.user_ping
GROUP BY user_id, window(time, '3 minutes')
ORDER BY
  end_time DESC,
  user_id ASC;
""")

DA.generate_avg_ping = _generate_avg_ping

# COMMAND ----------

def _generate_summary():
    schema = f"{DA.catalog_name}.{DA.schema_name}"
    print_sql(8, f"""
SELECT user_id, min(time) first_seen, max(time) last_seen, count(*) total_records, avg(ping) total_avg_ping
FROM {schema}.user_ping
GROUP BY user_id
ORDER BY user_id ASC;
""")

DA.generate_summary = _generate_summary
