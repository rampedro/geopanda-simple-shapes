import os
import time
import json
import logging
import pandas as pd
import geopandas as gpd
from flask import Flask, jsonify, render_template, Response, request
from shapely.geometry import mapping

app = Flask(__name__)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Function to load data from CSV files
def load_csv_data(file_path):
    try:
        data = pd.read_csv(file_path)
        return data.to_dict(orient='records')  # Convert to a list of dicts
    except Exception as e:
        logger.error(f"Error loading CSV file: {e}")
        return []

# STREAM ALL SHAPEFILE LAYERS (AVOID DUPLICATES)
def stream_shapefiles(base_path):
    seen_layers = set()

    for root, dirs, files in os.walk(base_path):
        shp_files = [f for f in files if f.endswith(".shp")]
        if not shp_files:
            continue

        for shp_file in shp_files:
            folder_rel_path = os.path.relpath(root, base_path).replace("\\", "/")
            shp_path = os.path.join(root, shp_file)

            unique_id = os.path.splitext(shp_file)[0].lower()
            if unique_id in seen_layers:
                logger.info(f"Skipping duplicate layer: {shp_file}")
                continue
            seen_layers.add(unique_id)

            # Check required sidecar files
            base_name = shp_file[:-4]
            required = [base_name + ext for ext in ['.shp', '.shx', '.dbf']]
            missing = [f for f in required if f not in files]
            if missing:
                logger.warning(f"Skipping {shp_path} — missing: {missing}")
                continue

            try:
                gdf = gpd.read_file(shp_path)
                gdf = gdf.to_crs(epsg=4326)
                simplified = gdf.simplify(0.01, preserve_topology=True)

                layer_data = {
                    "name": folder_rel_path,
                    "geojson": simplified.to_json()
                }

                logger.info(f"Streaming layer: {shp_path} ({len(gdf)} features)")
                yield f"data: {json.dumps(layer_data)}\n\n"
                time.sleep(0.1)  # simulate delay for progressive loading

            except Exception as e:
                logger.error(f"Failed to load {shp_path}: {e}")

# ROOT - MAIN PAGE
@app.route('/')
def index():
    return render_template('geoopanda-shape.html')  # This HTML will use JS to fetch streamed layers

@app.route('/stream_layer')
def stream_layer():
    name = request.args.get('name')
    if not name:
        return jsonify({"error": "Missing layer name"}), 400

    shape_file_path = os.path.join(os.getcwd(), 'shape-files', name.replace("/", os.sep))
    full_path = None

    # Try to find a .shp file
    for root, _, files in os.walk(shape_file_path):
        for f in files:
            if f.endswith('.shp'):
                full_path = os.path.join(root, f)
                break
        if full_path:
            break

    # If no .shp found, return error
    if not full_path:
        return jsonify({"error": "Shapefile not found"}), 404

    # Load related CSV data (for example, `proximity` or `income` data)
    csv_data_path = os.path.join(os.getcwd(), 'data', 'proximity_income_data.csv')  # Ensure this is a CSV file
    csv_data = load_csv_data(csv_data_path)

    try:
        gdf = gpd.read_file(full_path)
        gdf = gdf.to_crs(epsg=4326)

        def generate():
            for _, row in gdf.iterrows():
                feature = {
                    "type": "Feature",
                    "geometry": mapping(row.geometry),
                    "properties": row.drop("geometry").to_dict()
                }

                # Match the feature with the CSV data (for example, based on postal code)
                postal_code = feature['properties'].get('postalcode19')
                matching_data = next((item for item in csv_data if item['postalcode19'] == postal_code), None)

                if matching_data:
                    feature['properties'].update(matching_data)

                yield f"data: {json.dumps(feature)}\n\n"
                time.sleep(0.01)

        return Response(generate(), mimetype='text/event-stream')

    except Exception as e:
        return jsonify({"error": str(e)}), 500

# NEW API ENDPOINT TO GET ALL POSTAL CODES
@app.route('/postal_codes')
def postal_codes():
    csv_data_path = os.path.join(os.getcwd(), 'data', 'proximity_income_data.csv')
    csv_data = load_csv_data(csv_data_path)
    
    # Extract all unique postal codes from CSV data
    postal_codes = list({item['postalcode19'] for item in csv_data})
    
    return jsonify(postal_codes)

# STREAM INITIAL LIST OF ALL LAYERS (names only or simplified)
@app.route('/layer_list')
def layer_list():
    base_path = os.path.join(os.getcwd(), 'shape-files')
    layers = []
    seen_layers = set()

    for root, dirs, files in os.walk(base_path):
        for file in files:
            if file.endswith('.shp'):
                folder_rel_path = os.path.relpath(root, base_path).replace("\\", "/")
                name = os.path.splitext(file)[0].lower()
                if name not in seen_layers:
                    seen_layers.add(name)
                    layers.append(folder_rel_path)
    return jsonify(layers)

# START THE APP
if __name__ == '__main__':
    app.run(debug=True, threaded=True)
