# Generates INSERT statements to load Synthea providers.csv into Azure SQL.
# Splits into batch 1 (loaded up front) and batch 2 (held back to
# demonstrate incremental load). Run next to providers.csv.

import csv

with open("providers.csv") as f:
    rows = list(csv.DictReader(f))

def esc(s):
    return (s or "").replace("'", "''")

# adjust the split to your row count; last 10 held back for the increment
for label, chunk in [("batch1", rows[:273]), ("batch2", rows[273:283])]:
    with open(f"inserts_{label}.sql", "w") as out:
        for i in range(0, len(chunk), 200):   # 200 rows per INSERT block
            vals = ",\n".join(
                f"('{esc(r['Id'])}', '{esc(r['NAME'])}', '{esc(r['SPECIALITY'])}', "
                f"'{esc(r['CITY'])}', '{esc(r['STATE'])}')"
                for r in chunk[i:i+200])
            out.write("INSERT INTO dbo.providers "
                      "(provider_id, provider_name, specialty, city, state) VALUES\n"
                      f"{vals};\n\n")
