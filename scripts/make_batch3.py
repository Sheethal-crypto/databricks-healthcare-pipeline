# Generates a live-demo increment: clones a few existing rows under new
# primary keys so MERGE treats them as genuine inserts. Run next to the
# Synthea CSVs.

import csv

def clone_rows(infile, outfile, n, id_col):
    with open(infile, newline="") as f:
        rows = list(csv.DictReader(f))
        headers = rows[0].keys()
    picked = rows[:n]
    for r in picked:
        r[id_col] = r[id_col] + "-b3"   # new primary key = a genuine insert
    with open(outfile, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=headers)
        w.writeheader()
        w.writerows(picked)

clone_rows("patients.csv", "patients_batch3.csv", 15, "Id")
clone_rows("encounters.csv", "encounters_batch3.csv", 15, "Id")

def esc(s):
    return (s or "").replace("'", "''")

with open("providers.csv", newline="") as f:
    prows = list(csv.DictReader(f))[:5]
with open("inserts_batch3.sql", "w") as out:
    vals = ",\n".join(
        f"('{esc(r['Id'])}-b3', '{esc(r['NAME'])}', '{esc(r['SPECIALITY'])}', "
        f"'{esc(r['CITY'])}', '{esc(r['STATE'])}')" for r in prows)
    out.write("INSERT INTO dbo.providers "
              "(provider_id, provider_name, specialty, city, state) VALUES\n"
              f"{vals};\n")

print("batch3 ready: 15 patients, 15 encounters, 5 providers")
