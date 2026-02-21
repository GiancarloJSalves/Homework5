import duckdb
import requests

# 1. Connect to your database file
# Matches the path from your debug log
db_path = "/home/geo/Documents/Workspace/DTCHomework5/bruin/duckdb.db"
con = duckdb.connect(db_path)

# 2. Fetch the data manually from Chess.com API
# The tutorial asks for Magnus Carlsen and Hikaru Nakamura
players = ["MagnusCarlsen", "Hikaru"]
profiles = []

for player in players:
    print(f"Fetching profile for {player}...")
    response = requests.get(f"https://api.chess.com/pub/player/{player}")
    if response.status_code == 200:
        profiles.append(response.json())

# 3. Create the table and load the data
# We'll create it in a schema named 'dataset' to match your asset name 'dataset.players'
con.execute("CREATE SCHEMA IF NOT EXISTS dataset;")
con.execute("CREATE OR REPLACE TABLE dataset.players AS SELECT * FROM profiles;")

print(f"Successfully loaded {len(profiles)} profiles into {db_path}")
con.close()