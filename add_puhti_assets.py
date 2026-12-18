import pystac_client
import requests
import re
import argparse
import getpass
import configparser
from urllib.parse import urljoin

from utils.json_convert import convert_json_to_geoserver

if __name__ == "__main__":

    online_data_prefix = "https://www.nic.funet.fi/index/geodata/"
    roihu_data_prefix = "/dataset/project_2019680/"
    roihu_pattern = "at_roihu"
    config_filename = '../data_update_config.ini'

    parser = argparse.ArgumentParser()
    parser.add_argument("--collections", nargs="+", help="Specific collection", required=True)
    parser.add_argument("--host", type=str, help="Hostname of the selected STAC API", required=True)

    args = parser.parse_args()
    config = configparser.ConfigParser(interpolation=None)
    try:
        with open(config_filename) as config_file:
            config.read_file(config_file)
        pwd = config['geoserver']['password']
    except FileNotFoundError:
        print("No password given.")
        pwd = getpass.getpass("GeoServer Password: ")

    app_host = f"{args.host}/geoserver/rest/oseo/"
    catalog = pystac_client.Client.open(f"{args.host}/geoserver/ogc/stac/v1/", headers={"User-Agent":"update-script"})
    collections = args.collections

    for collection in collections:
        stac_col = catalog.get_child(collection)
        items = list(stac_col.get_items())
        number_of_items = len(items)
        added_roihu_link_count = 0
        
        for item in items:
            assets = item.assets
            # If Roihu assets added for some Items, skip them
            if any(roihu_pattern in asset_id for asset_id in assets):
                continue
            cloned_assets = []
            for asset in assets:
                cloned_asset = assets[asset].clone()
                cloned_asset.href = re.sub(online_data_prefix, roihu_data_prefix, cloned_asset.href)
                cloned_asset.title = re.sub("paituli", "roihu", cloned_asset.title)
                cloned_assets.append(cloned_asset)
            
            for clone in cloned_assets:
                item.add_asset(
                    key = clone.title,
                    asset = clone
                )

            item_dict = item.to_dict()
            converted_item = convert_json_to_geoserver(item_dict)
            request_point = f"collections/{stac_col.id}/products/{item.id}"
            r = requests.put(urljoin(app_host, request_point), json=converted_item, auth=("admin", pwd), headers={"User-Agent":"update-script"})
            r.raise_for_status()
            added_roihu_link_count += 1

        if added_roihu_link_count == 0:
            print(f"All Roihu links are already added for {stac_col.id}.")
        else:
            print(f"+ Added all Roihu links for {stac_col.id}. Number of additions: {added_roihu_link_count}/{number_of_items}")