import json
import os

def find_keys(node, path='', depth=0):
    if depth > 10: 
        return
    if isinstance(node, dict):
        for k, v in node.items():
            k_lower = k.lower()
            if any(x in k_lower for x in ('model', 'battery', 'level', 'percent', 'device', 'brand')):
                # Only print leaf/short values
                val_str = str(v)
                if len(val_str) < 200:
                    print(f"{path}.{k} -> {val_str}")
            find_keys(v, f"{path}.{k}", depth + 1)
    elif isinstance(node, list):
        for i, v in enumerate(node[:2]):
            find_keys(v, f"{path}[{i}]", depth + 1)

if os.path.exists("detection1.json"):
    print("--- detection1.json ---")
    try:
        find_keys(json.load(open("detection1.json", encoding="utf-8")))
    except Exception as e:
        print("Error:", e)

if os.path.exists("detection2.json"):
    print("\n--- detection2.json ---")
    try:
        find_keys(json.load(open("detection2.json", encoding="utf-8")))
    except Exception as e:
        print("Error:", e)
