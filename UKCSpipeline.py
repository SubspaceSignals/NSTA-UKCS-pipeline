import requests
import pandas as pd
import time
import os

origin = "https://services-eu1.arcgis.com/OZMfUznmLTnWccBc/arcgis/rest/services/UKCS_hydrocarbon_field_production_reports_PPRS_points_(WGS84)/FeatureServer/0/query" #path to api service

filedir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
datadir = os.path.join(filedir, "data")
os.makedirs(datadir, exist_ok=True)

bronzepath = os.path.join(datadir, "pprs_raw.parquet")
silverpath= os.path.join(datadir, "silver_level.parquet")
calendarpath= os.path.join(datadir, "gold_calendar.parquet")
fieldspath= os.path.join(datadir, "gold_fields.parquet")
datapath= os.path.join(datadir, "gold_data.parquet")

def get_checkpoint(path):
    if not os.path.exists(path):
        return None
    existingfile = pd.read_parquet(path)
    return existingfile["PERIODDATE"].max()                          #Return last limit of data collected for update

def create_where_clause(checkpoint):
    if checkpoint is None:
        return "1=1"
    datetime = pd.to_datetime(checkpoint, unit="ms")                #convert epoch to date for arcgis
    return f"PERIODDATE > DATE '{datetime.strftime('%Y-%m-%d')}'"   #Return output of datetime

def basin_area_from_region(area):
    if pd.isna(area):
        return "Unknown"
    
    i = str(area).upper()
    if "SNS" in i or "SOUTHERN" in i:
        return "Southern North Sea"
    if "CNS" in i or "CENTRAL" in i:
        return "Central North Sea"
    if "NNS" in i or "NORTHERN" in i:
        return "Northern North Sea"
    if "WOS" in i or "WEST OF SHETLAND" in i:
        return "West of Shetland"
    if i == "IS" or "IRISH" in i:
        return "Irish Sea"                                          #substring issue avoidance
    if "LAND" in i or "ONSHORE" in i:
        return "Onshore"
    return area                                                      #displaynames conversion for basin tags via fieldarea

def fetch_data_batch(origin, where_clause, batch_volume = 1000):
    records = []
    offset = 0
    while True:
        parameters = {
            "where": where_clause,              #collection of new months data or full collection if first pull
            "outFields": "*",                   #all columns
            "f": "json",                        #arcgis json format output
            "resultOffset": offset,             #batch of records to retrieve
            "resultRecordCount": batch_volume,  #size of batch to return
            "returnGeometry": "true",           #field latitude and longitude to be returned
            "outSR": 4326,                      #EPSG code to return as latitude and longitude
        }

        response = requests.get(origin, params= parameters, timeout=120)    #API call
        response.raise_for_status()                                         #HTTP status code callout
        data = response.json()                                              #Return json as python interperable
        features = data.get("features", [])
        if not features:
            break                               #Features is the parent of attributes, if empty, no more data

        for each in features:
            rows = each["attributes"]
            if each.get("geometry"):            #geometry is a layer down in attributes
                rows["longitude"] = each["geometry"].get("x")
                rows["latitude"] = each["geometry"].get("y")
            records.append(rows)
        
        if len(features) < batch_volume:
            break                               #less than 1000 signifies final call

        offset += batch_volume

        time.sleep(0.5)
    
    return pd.DataFrame(records)


def main():

    ###Bronze layer###
    
    checkpoint = get_checkpoint(bronzepath)
    where_clause = create_where_clause(checkpoint)
    print(f"Checkpoint: {checkpoint} -> where: {where_clause}")
    calldf = fetch_data_batch(origin, where_clause)

    if checkpoint is None:
        combination = calldf
    else:
        existing = pd.read_parquet(bronzepath)
        combination = pd.concat([existing,calldf], ignore_index= True)

    print(f"{len(calldf):,} rows added, total length now {len(combination):,}")
    combination.to_parquet(bronzepath, index= False)                                            #Bronze layer outputted


    ###Creating silver layer###

    frame = pd.read_parquet(bronzepath)                                              #Load

    frame["PERIODDATE"] = pd.to_datetime(frame["PERIODDATE"], unit = "ms")                      # Epoch to real date-time

    keepset = [
        "FIELDNAME", "FIELDAREA", "LOCATION", "ORGGRPNM", "PERIODDATE", "longitude", "latitude", #Attributes and Lat/Long
        "OILPRODM3", "AGASPROKSM", "DGASPROKSM", "GCONDVOL",                                    #Production volumes (M3, KSM3, KSM3, M3)
        "WATPRODVOL", "INJWATVOL", "REINJWATVO",                                              #Water prod, inject, and reinject
        "GASFLARVOL", "GASVENTVOL", "GASPIPVOL", "GASINJVOL",                                  #Gas flared, vented, to pipeline, injected
    ]

    frame = frame[keepset].copy()                                                               #Keep only that which will be used in reporting

    measures = [
        "OILPRODM3", "AGASPROKSM", "DGASPROKSM", "GCONDVOL", "WATPRODVOL", "INJWATVOL",
        "REINJWATVO","GASFLARVOL", "GASVENTVOL", "GASPIPVOL", "GASINJVOL",
    ]                                                                                           #Pandas convert to numeric value

    for each in measures:
        frame[each] = pd.to_numeric(frame[each], errors= "coerce").fillna(0)            #Error handling

    attriblatlong = ["FIELDAREA", "LOCATION", "ORGGRPNM", "longitude", "latitude"]

    silverdf = (
        frame.groupby(["FIELDNAME", "PERIODDATE"], as_index=False)
        .agg({**{c: "sum" for c in measures},
                **{c: "first" for c in attriblatlong}})
                )                                                                               #Aggregation to field and month removing duplicate rows


    #Creating reporting values
    silverdf["TOTAL_GAS_KSM3"] = silverdf["AGASPROKSM"] + silverdf["DGASPROKSM"]
    silverdf["FLARED_VENTED_KSM3"] = silverdf["GASFLARVOL"] + silverdf["GASVENTVOL"]
    silverdf["WATER_CUT"] = (silverdf["WATPRODVOL"] / (silverdf["WATPRODVOL"] + silverdf["OILPRODM3"])).where( silverdf["OILPRODM3"] > 100) #Only oil producer values

    print(f"\nSilverdf: {len(silverdf):,} x {silverdf.shape[1]} rows x columns, 1 row per field per month")
    print(f"\nDate range: {silverdf['PERIODDATE'].min().date()} - {silverdf['PERIODDATE'].max().date()}")

    silverdf.to_parquet(silverpath)

    ###Gold layer###

    ###date table###

    silverdf["PERIODDATE"] = silverdf["PERIODDATE"].dt.to_period("M").dt.to_timestamp() # Flooring dates to ensure no duplicate entries from more than one a month

    cal_date = (
        silverdf[["PERIODDATE"]]
        .drop_duplicates()
        .sort_values("PERIODDATE")
        .reset_index(drop=True))                                                        #Create date range

    cal_date["DateKey"] = (cal_date["PERIODDATE"].dt.year * 100 + cal_date["PERIODDATE"].dt.month) #PERIODYRMN link
    cal_date["Year"] = cal_date["PERIODDATE"].dt.year
    cal_date["Quarter"] = cal_date["PERIODDATE"].dt.quarter
    cal_date["Month"] = cal_date["PERIODDATE"].dt.month
    cal_date["MonthName"] = cal_date["PERIODDATE"].dt.strftime("%B")
    cal_date = cal_date[["DateKey", "PERIODDATE", "Year", "Quarter", "Month", "MonthName"]]

    ###field table###
    #Note, operator not present since field owner changes over time


    field_tab = (silverdf.groupby("FIELDNAME", as_index= False)
                .agg({"FIELDAREA": "first",
                    "LOCATION": "first",
                    "longitude": "first",
                    "latitude": "first",}))                                  #collect field attributes

    field_tab["FieldKey"] = range(len(field_tab))                                 #tag each field
    field_tab["Area"] = field_tab["FIELDAREA"].apply(basin_area_from_region)    #name of each field region

    firstproducemonth = (
        silverdf[silverdf["OILPRODM3"] + silverdf["TOTAL_GAS_KSM3"] > 0]
        .groupby("FIELDNAME")["PERIODDATE"].min()
        .rename("FirstProduction"))                                             #Date of first production via first signal
    field_tab = field_tab.merge(firstproducemonth, on="FIELDNAME", how="left")  #Add to fields


    ###data table###
    data_tab = silverdf.merge(field_tab [["FieldKey", "FIELDNAME"]], on="FIELDNAME", how="left")
    data_tab = data_tab.merge(cal_date[["PERIODDATE", "DateKey"]], on = "PERIODDATE", how = "left")
    data_tab =     data_tab[["FieldKey", "DateKey", "ORGGRPNM",
                    "OILPRODM3", "AGASPROKSM", "DGASPROKSM", "GCONDVOL", "TOTAL_GAS_KSM3",
                    "WATPRODVOL", "INJWATVOL", "REINJWATVO", "WATER_CUT",
                    "GASFLARVOL", "GASVENTVOL", "GASINJVOL",
                    "GASPIPVOL", "FLARED_VENTED_KSM3",]].rename(columns={"ORGGRPNM": "Operator"})


    ###Pipeline tables

    cal_date.to_parquet(calendarpath, index = False)
    field_tab.to_parquet(fieldspath, index = False)
    data_tab.to_parquet(datapath, index = False)

    print(f"Calendar: {len(cal_date):,} rows")
    print(f"Fields: {len(field_tab):,} rows")
    print(f"Data: {len(data_tab):,} rows")

if __name__ == "__main__":
    main()
