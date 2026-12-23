import requests
import os
import time
import zipfile
import shutil
import re
from tqdm import tqdm
import polars as pl
from src.discovery import (
    DEFAULT_HEADERS,
    _is_zip_response,
    fetch_indec_catalog_urls,
)
from src.merge import align_and_concat, save_dataframe_as_zip
from src.models import Quarter
from src.quality import read_eph_table


def create_key_list(last_quarter, start_quarter='16-2T'):
    quarters = Quarter.parse(start_quarter).range_to(Quarter.parse(last_quarter))
    return [q.code for q in quarters]


def create_url_list(key_list, *, use_catalog=True):
    catalog = fetch_indec_catalog_urls() if use_catalog else {}
    return [
        catalog.get(Quarter.parse(key), Quarter.parse(key).indec_url())
        for key in key_list
    ]


def create_known_urls(last_known_quarter='24-1T', *, use_catalog=True):
    quarters = Quarter.parse('16-2T').range_to(Quarter.parse(last_known_quarter))
    catalog = fetch_indec_catalog_urls() if use_catalog else {}
    return {q.code: catalog.get(q, q.indec_url()) for q in quarters}

def create_folder_and_download(url_dict):
    # Create the "data" folder if it doesn't exist
    if 'data' not in os.listdir():
        os.makedirs('data')
        os.makedirs('data/zip')

    # Download the files
    for key in tqdm(url_dict, desc='Downloading files'):
        url = url_dict[key]
        response = requests.get(
            url, headers=DEFAULT_HEADERS, stream=True, timeout=60
        )

        # Verify Content-Type too, since INDEC returns HTTP 200 HTML for missing paths
        if _is_zip_response(response):
            with open(f'data/zip/{key}.zip', 'wb') as f:
                f.write(response.content)

            # Try to avoid DDoS detection
            time.sleep(1)

        else:
            print(f'Failed to download {key} ({url}): HTTP {response.status_code}')

def check_zip_files():
    error_files = 0
    zip_dir = 'data/zip'

    for file in os.listdir(zip_dir):
        zip_path = os.path.join(zip_dir, file)
        try:
            with zipfile.ZipFile(zip_path, 'r') as z:
                z.testzip()
        except zipfile.BadZipFile:
            error_files += 1
            print(f'{file} is not a valid zip file')

    if error_files == 0:
        print('It looks like all the zip files are valid')
    else:
        print(f'Found {error_files} invalid zip file(s)')

def extract_rename_and_move(key):
    """This function extracts the .txt files from the .zip file, renames them 
    and moves them to the correct folders (data/individual and data/hogar). To
    simplify the code a bit it creates a folder called extracted, which it uses 
    to store the extracted files, and it deletes the folder at the end 
    Args:
        key (str): the key corresponding to the quarter. Its format should be
        yy-QT, so that, for example, 23-2T is the second quarter of 2023.
    """
    # Create the folders inside the "data" folder
    if 'individual' not in os.listdir('data'):
        os.mkdir('data/individual')
    if 'hogar' not in os.listdir('data'):
        os.mkdir('data/hogar')

    # Creating the "extracted" directory
    extr_dir = 'data/extracted'
    if not os.path.exists(extr_dir):
        os.makedirs(extr_dir)

    zip_dir = f'data/zip/{key}.zip'

    # Extracting the files without the folders
    with zipfile.ZipFile(zip_dir, 'r') as z:
        for i in z.namelist():
            filename = os.path.basename(i)
            # Skip directories
            if not filename:
                continue

            source = z.open(i)
            target_path = os.path.join(extr_dir, filename)
            with open(target_path, "wb") as target:
                shutil.copyfileobj(source, target)
            source.close()

    # Regex patterns to try to avoid problems with filenames
    hogar_re = r'[hH][oO][gG][aA][rR]'
    individual_re = r'[iI][nN][dD][iI][vV][iI][dD][uU][aA][lL]'

    # Looping over the recently extracted files
    for filename in os.listdir(extr_dir):
        old_path = os.path.join(extr_dir, filename)

        # Finding the "hogar" data
        if re.search(hogar_re, filename) and filename.endswith('.txt'):
            new_filename = f'{key}-hogar.txt'
            new_path = os.path.join('data', 'hogar', new_filename)
            os.rename(old_path, new_path)

        # Finding the "individual" data
        elif ((re.search(individual_re, filename) or 'personas' in filename) and
              filename.endswith('.txt')):
            new_filename = f'{key}-individual.txt'
            new_path = os.path.join('data', 'individual', new_filename)
            os.rename(old_path, new_path)

    # Deleting the "extracted" folder with all of its contents
    shutil.rmtree(extr_dir)

def extract_all_and_remove_folder(url_dict):
    for key, value in url_dict.items():
        extract_rename_and_move(key)
    shutil.rmtree('data/zip')

def check_file_existence(url_dict):
    equal_counter = 0
    for file in os.listdir('data/individual'):
        for key, value in url_dict.items():
            if file[:5] == key:
                equal_counter += 1
                continue

    if equal_counter == len(url_dict):
        print('All the files for the individual dataset are available.')
    else:
        print(f'There are {len(url_dict) - equal_counter} missing files')

    # Checking if all the files for the hogar dataset are there
    equal_counter = 0
    for file in os.listdir('data/hogar'):
        for key, value in url_dict.items():
            if file[:5] == key:
                equal_counter += 1
                continue

    if equal_counter == len(url_dict):
        print('All the files for the hogar dataset are available.')
    else:
        print(f'There are {len(url_dict) - equal_counter} missing files')

def read_and_format(
    path, schema=None, schema_overrides=None, strict_columns=True
):
    """Read an INDEC EPH TXT file safely and enforce official column types."""
    return read_eph_table(
        path,
        schema=schema or {},
        separator=';',
        decimal_comma=True,
        source_name=str(path),
        schema_overrides=schema_overrides,
        strict_columns=strict_columns,
    )

def process_txt_files(
    file_paths, schema=None, schema_overrides=None, strict_columns=True
):
    """Read and merge multiple INDEC EPH TXT files with dtype validation."""
    final_df = None
    effective_schema = dict(schema) if schema else {}
    if schema_overrides:
        effective_schema.update(schema_overrides)

    for index, path_str in enumerate(file_paths):
        # Read and format the current file
        current_df = read_and_format(
            path_str,
            schema=schema,
            schema_overrides=schema_overrides,
            strict_columns=strict_columns,
        )

        # Printing for debugging purposes
        print(f"Processing file: {path_str},", "shape:", current_df.shape)

        if index == 0:
            # Initialize with the first file
            final_df = current_df
        else:
            final_df = align_and_concat(
                final_df, current_df, schema=effective_schema
            )

    return final_df