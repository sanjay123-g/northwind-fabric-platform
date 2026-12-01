# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e55e5690-0fae-4f17-b97e-4fac3d3198f4",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "82b494dc-d048-486d-9dc1-61aed01f62a3",
# META       "known_lakehouses": [
# META         {
# META           "id": "e55e5690-0fae-4f17-b97e-4fac3d3198f4"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Prints a ready-to-run cell that creates empty copies of every silver table (schema only, no data).
tables = sorted(t.name for t in spark.catalog.listTables("dbo") if not t.isTemporary)
lines = ["stmts = ["]
for t in tables:
    cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in spark.table(f"dbo.{t}").schema.fields)
    lines.append(f'    "CREATE TABLE IF NOT EXISTS dbo.{t} ({cols}) USING DELTA",')
lines += ["]", "for s in stmts:", "    spark.sql(s)", "print(len(stmts), 'tables created')"]
print("\n".join(lines))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
