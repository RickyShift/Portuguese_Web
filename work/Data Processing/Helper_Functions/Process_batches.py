import sqlite3
from collections import defaultdict

def get_batch_data(cur, table, page_ids):
    """Fetches all links for a set of page IDs in one query and groups them."""
    placeholders = ','.join(['?'] * len(page_ids))
    # Note: Using rowid or specific column names is faster than SELECT *
    query = f"SELECT * FROM {table} WHERE page_id IN ({placeholders})"
    cur.execute(query, page_ids)
    
    mapping = defaultdict(list)
    for row in cur.fetchall():
        d = dict(row)
        pid = d.pop('page_id') # Remove page_id from the dict, use as key
        mapping[pid].append(d)
    return mapping

def process_batches(conn, batch_size=2000, start_batch=None, action=lambda x:x):
    
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    # 2. Resumption Logic
    if start_batch is None:
        try:
            with open(f"{action.__name__}_checkpoint.txt", 'r') as f:
                batch_index = int(f.read().strip()) + 1
                print(f"Resuming from batch {batch_index}")
        except Exception:
            print(f"{action.__name__}_checkpoint.txt not found. Make start_batch = 0 or check your files.")
            return # TEMP
            batch_index = 0
    else:
        batch_index = start_batch

    while True:
        offset = batch_index * batch_size
        # Get the main page records
        rows = list(cur.execute(
            "SELECT id, url, count, count_internal, count_external, capture_date FROM pages ORDER BY id LIMIT ? OFFSET ?", 
            (batch_size, offset)
        ))
        
        if not rows:
            print("Processing complete.")
            break

        page_ids = [r['id'] for r in rows]
        
        # 3. Bulk Fetch (The "N+1" Fix)
        # We fetch all links for the entire batch in 2 queries instead of 2,000
        inlinks_map = get_batch_data(cur, "inlinks", page_ids)
        outlinks_map = get_batch_data(cur, "outlinks", page_ids)

        # Lists to store bulk updates
        update_pages = []
        new_inlinks = []
        new_outlinks = []
        pages_to_delete_links = [] # To clear old links before inserting new ones

        print(f"Processing batch {batch_index} ({len(rows)} rows)...")

        for page in rows:
            # Prepare the entry object
            pd = page['capture_date']
            dates = [d.strip() for d in pd.split(',') if d.strip()] if pd else []
            
            entry = {
                "id": page["id"],
                "url": page["url"],
                "count": page["count"],
                "countInternal": page["count_internal"],
                "countExternal": page["count_external"],
                "captureDate": dates,
                "inlinks": inlinks_map.get(page["id"], []),
                "outlinks": outlinks_map.get(page["id"], [])
            }

            modified = action(entry)

            if modified is not None:
                # Prepare page update
                cap_date_str = ",".join(modified["captureDate"]) if modified.get("captureDate") else None
                update_pages.append((
                    modified["url"], modified["count"], modified["countInternal"], 
                    modified["countExternal"], cap_date_str, page["id"]
                ))

                # Prepare link updates (Delete old, Insert new)
                pages_to_delete_links.append((page["id"],))
                
                for link in modified.get("inlinks", []):
                    new_inlinks.append((page["id"], link.get("date"), link.get("source"), link.get("anchor")))
                
                for link in modified.get("outlinks", []):
                    # Fixed typo 'tarhet' from original code to 'target'
                    target = link.get("target") or link.get("tarhet") 
                    new_outlinks.append((page["id"], link.get("date"), target, link.get("anchor")))

        # 4. Bulk Commit to Database
        try:
            if update_pages:
                cur.executemany(
                    "UPDATE pages SET url=?, count=?, count_internal=?, count_external=?, capture_date=? WHERE id=?", 
                    update_pages
                )
                
                # Update links
                cur.executemany("DELETE FROM inlinks WHERE page_id=?", pages_to_delete_links)
                cur.executemany("DELETE FROM outlinks WHERE page_id=?", pages_to_delete_links)
                
                if new_inlinks:
                    cur.executemany("INSERT INTO inlinks (page_id, date, source, anchor) VALUES (?,?,?,?)", new_inlinks)
                if new_outlinks:
                    cur.executemany("INSERT INTO outlinks (page_id, date, target, anchor) VALUES (?,?,?,?)", new_outlinks)

            conn.commit()
            
            with open(f"{action.__name__}_checkpoint.txt", 'w') as f:
                f.write(str(batch_index))
            
            batch_index += 1

        except KeyboardInterrupt:
            print(f"\nStopped. Batch {batch_index} not fully committed.")
            break
        except Exception as e:
            print(f"Error in batch {batch_index}: {e}")
            conn.rollback()
            break