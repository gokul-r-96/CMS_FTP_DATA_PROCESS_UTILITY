import shutil
from pathlib import Path

# --- CONFIG ---
src_root = Path(r"D:/dcu_utility_win_bundle_with_tcs_plus_main_config/Data_Files/RAW_DATA_SRC")      # Folder where DCU_01 is
dest_root = Path(r"D:/dcu_utility_win_bundle_with_tcs_plus_main_config/Data_Files/RAW_DATA_1")       # Destination folder for copies
num_copies = 10
src_folder_name = "DCU_1"                 # Source folder name

# Paths
src_folder = src_root / src_folder_name

# Check source exists
if not src_folder.exists():
    raise FileNotFoundError(f"Source folder does not exist: {src_folder}")

# Create destination root if it doesn't exist
dest_root.mkdir(parents=True, exist_ok=True)

# --- CREATE COPIES ---
for i in range(1, num_copies + 1):
    dest_folder_name = f"DCU_{i:d}"   # DCU_01, DCU_02, ... DCU_400
    dest_folder = dest_root / dest_folder_name
    if dest_folder.exists():
        print(f"Skipping existing folder: {dest_folder}")
        continue
    shutil.copytree(src_folder, dest_folder)
    print(f"Copied {src_folder} -> {dest_folder}")

print(f"\nDone! {num_copies} copies created in {dest_root}")