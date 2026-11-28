To set up the project on a new machine: 

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt


To downlad GH archive data, run the following command in your terminal (make sure each command is run in the appropriate
directory data/hourly, data/daily, data/weekly):

Single hour (/hourly): curl -o 2015-01-01-15.json.gz https://data.gharchive.org/2015-01-01-15.json.gz   

24 hours (/daily): 
for i in {0..23}; do
  curl -o "2015-01-01-$(printf '%02d' $i).json.gz" "https://data.gharchive.org/2015-01-01-$(printf '%02d' $i).json.gz"
done   

A week (/weekly): 
for d in {01..7}; do
  for h in {0..23}; do
    curl -o "2015-01-${d}-${h}.json.gz" "https://data.gharchive.org/2015-01-${d}-${h}.json.gz"
  done
done   