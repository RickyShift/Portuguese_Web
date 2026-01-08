import requests
from pathlib import Path

base_url = "https://arquivo.pt/datasets/linkgraphs/PWA9609/part-r-"
end_url = ".tar.gz"

file_number = 0
total_num_files = 300

while file_number < total_num_files:
    url = f"{base_url}{file_number:05d}{end_url}"
    filename = Path(url).name

    print(f"Downloading {filename}...")

    r = requests.get(url, stream=True)
    r.raise_for_status()

    with open(filename, "wb") as f:
        for chunk in r.iter_content(chunk_size=8192):
            if chunk:
                f.write(chunk)

    file_number += 1