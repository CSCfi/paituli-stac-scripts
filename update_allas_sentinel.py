import pystac
import rasterio
import re
import getpass
import configparser
import argparse
import requests
import pystac_client
import time
from urllib.parse import urljoin
from datetime import datetime
from shapely.geometry import box, mapping
from pystac.extensions.eo import EOExtension
from pystac.extensions.projection import ProjectionExtension
from rasterio.errors import RasterioIOError

from utils.json_convert import convert_json_to_geoserver
from utils.allas_sentinel import get_sentinel2_bands, init_client, get_buckets, transform_crs, get_granule_metadata, get_metadata_content, get_metadata_from_xml

def make_item(uri, metadatacontent, granule_metadata):
    """
        uri: The SAFE ID of the item (currently URL of the image, could be changes to SAFE later)
        metadatacontent: Metadata dict got from get_metadata_content()
        granule_metadata: GRANULE metadata dict containing CRS string, shapes and geopositions for different resolutions from get_granule_metadata()
    """
    params = {}
    if re.match(r".+?\d{4}/S2(A|B)", uri):
        params['id'] = uri.split("/")[5].split('.')[0]
    else:
        params['id'] = uri.split('/')[4].split('.')[0]
    
    with rasterio.open(uri) as src:
        # as lat,lon
        params['bbox'] = transform_crs(list([src.bounds]), granule_metadata['CRS'])
        params['geometry'] = mapping(box(*params['bbox']))

    mtddict = get_metadata_from_xml(metadatacontent)

    # Datetime from filename
    params['datetime'] = datetime.strptime(uri.split('_')[2][0:8], '%Y%m%d')

    params['properties'] = {}
    params['properties']['eo:cloud_cover'] = mtddict['cc_perc']
    #following are not part of eo extension
    params['properties']['data_cover'] = mtddict['data_cover']
    params['properties']['orbit'] = mtddict['orbit']
    params['properties']['baseline'] = mtddict['baseline']
    # following are part of general metadata hardcoded for Sentinel-2
    params['properties']['platform'] = 'sentinel-2'
    params['properties']['instrument'] = 'msi'
    params['properties']['constellation'] = 'sentinel-2'
    params['properties']['mission'] = 'copernicus'
    params['properties']['proj:epsg'] = int(granule_metadata['CRS'])
    params['properties']['gsd'] = 10.0

    stacItem = pystac.Item(**params)

    # Adding the EO and Projecting Extensions to the item
    eo_ext = EOExtension.ext(stacItem, add_if_missing=True)
    eo_ext.bands = [s2_bands[band]['band'] for band in s2_bands]
    proj_ext = ProjectionExtension.ext(stacItem, add_if_missing=True)
    proj_ext.apply(epsg = int(granule_metadata['CRS']), transform = granule_metadata['transforms']['10'])

    return stacItem

def add_asset(stacItem, uri, granule_metadata=None, thumbnail=False):

    """ 
        Adds an asset to the STAC Item based on whether the asset is a thumbnail or an image. 
        stacItem: stac.Item object
        uri: Image URL
        granule_metadata: Granule metadata dict containing CRS string, shapes and transform for different resolutions from get_granule_metadata()
        thumbnail: Boolean value indicating if the asset is a thumbnail or not
    """

    if uri.endswith('geo.jp2'): # A few special cases where there were differently named image files that contained different metadata
        splitter = uri.split('/')[-1].split('.')[0].split('_')
        full_bandname = '_'.join(splitter[-3:-1])
        band = splitter[-3]
        resolution = splitter[-2].split('m')[0]
        asset = pystac.Asset(
            href=uri,
            title=full_bandname,
            media_type=pystac.MediaType.JPEG2000,
            roles=["data"],
            extra_fields= {
                'gsd': float(resolution),
                'proj:shape': granule_metadata['shapes'][resolution],
                'proj:transform': granule_metadata['transforms'][resolution]
            }
        )
        if band in s2_bands:
            asset_eo_ext = EOExtension.ext(asset)
            asset_eo_ext.bands = [s2_bands[band]["band"]]

        stacItem.add_asset(
            key=full_bandname,
            asset=asset
        )
        
        return stacItem

    if not thumbnail: # If the asset is a standard image
        splitter = uri.split('/')[-1].split('.')[0].split('_')
        full_bandname = '_'.join(splitter[-2:])
        band = splitter[-2]
        resolution = splitter[-1].split('m')[0]
        asset = pystac.Asset(
                href=uri,
                title=full_bandname,
                media_type=pystac.MediaType.JPEG2000,
                roles=["data"],
                extra_fields= {
                    'gsd': float(resolution),
                    'proj:shape': granule_metadata['shapes'][resolution],
                    'proj:transform': granule_metadata['transforms'][resolution]
                }
        )
        if band in s2_bands:
            asset_eo_ext = EOExtension.ext(asset)
            asset_eo_ext.bands = [s2_bands[band]["band"]]

        stacItem.add_asset(
            key=full_bandname, 
            asset=asset
        )

    else: # If the asset is a thumbnail image
        # Thumbnail is always 343 x 343
        # with rasterio.open(uri) as src:
        #     shape = src.shape

        media_type = pystac.MediaType.JPEG2000 if uri.endswith('jp2') else pystac.MediaType.JPEG
        asset = pystac.Asset(
                href=uri,
                title="Thumbnail image",
                media_type=media_type,
                roles=["thumbnail"],
                extra_fields= {
                    'proj:shape': (343, 343),
                }
        )

        stacItem.add_asset(
            key="thumbnail", 
            asset=asset
        )

    return stacItem

def update_catalog(app_host, csc_collection):

    # Use the given AWS profile. If not given, the default is used.
    if args.profile:
        profile_name = args.profile
    else:
        profile_name = None

    s3_client = init_client(profile_name)
    buckets = get_buckets(s3_client)
    session = requests.Session()
    session.auth = ("admin", pwd)
    log_headers = {"User-Agent": "update-script"} # Added for easy log-filtering
    original_csc_collection_ids = {item.id for item in csc_collection.get_all_items()}
    print(" * CSC Items collected.")
    items_to_add = {}

    for bucket in buckets:

        # Usual list_objects_v2 function only lists up to 1000 objects so pagination is needed when using a client
        paginator = s3_client.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=bucket)
        # Get content keys that are not empty
        bucketcontents = [key for key in pages.search('Contents[].Key') if key is not None]
        
        # Gather needed contents into different lists containing filenames
        bucketcontent_jp2 = [x for x in bucketcontents if x.endswith('jp2')]
        bucketcontent_mtd = [x for x in bucketcontents if x.endswith('MTD_MSIL2A.xml')]
        bucketcontent_crs = [x for x in bucketcontents if x.endswith('MTD_TL.xml')]
        bucketcontent_jpg = [x for x in bucketcontents if x.endswith('-ql.jpg')]

        exclude = {'index.html'}
        listofsafes = list(set(list(map(lambda x: x.split('/')[0], bucketcontents))) - exclude)
        # One project includes pseudofolders in the path representing the years, with this check, get the actual SAFEs instead
        if any(re.match(r"\d{4}", safe) for safe in listofsafes):
            listofsafes.clear()
            listofsafes = list(set(list(map(lambda x: x.split('/')[1], bucketcontents))) - exclude)

        for safe in listofsafes:
            
            # SAFE-filename without the subfix
            safename = str(safe.split('.')[0])

            # IF safename is in Collection, the items are already added
            if safename in original_csc_collection_ids:
                continue

            metadatafile = ''.join((x for x in bucketcontent_mtd if safename in x))
            granule_metadatafile = ''.join((x for x in bucketcontent_crs if safename in x))
            if not metadatafile or not granule_metadatafile:
                # If there is no metadatafile or Granule-metadatafile, the SAFE does not include data relevant to the script
                continue
            # THIS FAILS WITH FOLDER BUCKETS
            safe_granule_metadata = get_granule_metadata(get_metadata_content(bucket, granule_metadatafile, s3_client))
            
            # only jp2 that are image bands
            jp2images = [x for x in bucketcontent_jp2 if safename in x and 'IMG_DATA' in x]
            # if there are no jp2 imagefiles in the bucket, continue to the next bucket
            if not jp2images:
                continue
            
            if bucketcontent_jpg:
                previewimage = next(x for x in bucketcontent_jpg if safename in x)
            else:
                # jp2 that are preview images
                previewimage = next(x for x in bucketcontent_jp2 if safename in x and 'PVI' in x)
            metadatacontent = get_metadata_content(bucket, metadatafile, s3_client)
            
            for image in jp2images:

                uri = 'https://a3s.fi/' + bucket + '/' + image

                # Get the item if it's added during the update, if None, the item is made and preview image added
                if safename not in items_to_add:
                    try: # Non-public items won't be able to be made -> skip them
                        item = make_item(uri, metadatacontent, safe_granule_metadata)
                    except RasterioIOError:
                        print(f"Private bucket {safename}:\n  URL {uri}")
                        break
                    print(f"Adding {safename}")
                    items_to_add[safename] = item
                    csc_collection.add_item(item)
                    add_asset(item, uri, safe_granule_metadata)
                    add_asset(item, 'https://a3s.fi/' + bucket + '/' + previewimage, None, True)
                else:
                    item = items_to_add[safename]
                    add_asset(item, uri, safe_granule_metadata)

    for item in items_to_add:
        item_dict = items_to_add[item].to_dict()
        converted_item = convert_json_to_geoserver(item_dict)
        request_point = f"collections/{csc_collection.id}/products"
        r = session.post(urljoin(app_host, request_point), headers=log_headers, json=converted_item)
        r.raise_for_status()
        
    if items_to_add:
        print(f" + Number of items added: {len(items_to_add)}")
        # Update the extents from the Allas Items
        csc_collection.update_extent_from_items()
        collection_dict = csc_collection.to_dict()
        converted_collection = convert_json_to_geoserver(collection_dict)
        request_point = f"collections/{csc_collection.id}"

        r = session.put(urljoin(app_host, request_point), headers=log_headers, json=converted_collection)
        r.raise_for_status()
        print(" + Updated Collection Extents.")
    else:
        print(" * All items present.")

if __name__ == "__main__":

    """
    The first check for REST API password is from a config file. 
    If a config file is not found, the script prompts the user to give a password through CLI
    """

    s2_bands = get_sentinel2_bands()

    config_filename = '../data_update_config.ini'
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", type=str, help="Hostname of the selected STAC API", required=True)
    parser.add_argument("--profile", type=str, help="AWS profile to be used.")

    args = parser.parse_args()

    config = configparser.ConfigParser(interpolation=None)
    try:
        with open(config_filename) as config_file:
            config.read_file(config_file)
        pwd = config['geoserver']['password']
    except FileNotFoundError:
        print("Password not given as an argument and no config file found")
        pwd = getpass.getpass(prompt="GeoServer password: ")
    
    start = time.time()

    app_host = f"{args.host}/geoserver/rest/oseo/"
    csc_catalog = pystac_client.Client.open(f"{args.host}/geoserver/ogc/stac/v1/", headers={"User-Agent":"update-script"})
    csc_collection = csc_catalog.get_collection("sentinel2-l2a")
    print(f"Updating STAC Catalog at {args.host}")
    update_catalog(app_host, csc_collection)

    end = time.time()
    print(f"Script took {end-start:.2f} seconds")