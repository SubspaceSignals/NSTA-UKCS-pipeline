# Medallion ETL: NSTA UKCS WGS84 Production Data to Parquet Star Schema to PowerBI Report

![UKCS Live Report Dashboard with slicers default](Images/reportexample.png)

Further samples of the report are available in the `images` folder, and described at the end of this document. Instructions for running the pipeline are available at the end of this document.



## Architecture

### Bronze:
ArcGIS API is called with parameters defined to return all data that are useful for reporting. Calls are batched to 1000 records at a time with a break for politeness, and are appended per batch until all records are collected, before being saved as a parquet file. After the first run, the latest date checkpoint is consulted and data after this point are collected on rerunning.

### Silver:
Raw parquet file is read into a dataframe for manipulation; the time value is converted to a proper date-time. A keepset is defined for all the values that will be used in reporting/measures to remove functionless columns. All numerical columns have values coerced to numeric, and NA values are set as 0. Factual time-independent attributes like location, field and area are retained as first value per group. Measurements are then aggregated per month per field and factual attributes are attached to each field. Total Gas, Flared and Vented gas, and water cut are then defined, which are used in reporting.

### Gold:
Data prepared for reporting, date-time values are floored to month. Calendar table is created with distinct month, quarter, year columns, DateKey created in order to build BI relationship for time charting and allowing charting without hierarchy, Field table created to host time-independent facts, with conversion of location jargon to user friendly values, first production month synthesised and FieldKey created for Many-to-1 relationship. Data table created with all fluid and gas production, injection, emission measures. All 3 tables to parquet for PowerBI loading.

## Incremental Data Capture

At over 100MB, data capture on refresh becomes inefficient and causes unnecessary server load, hence the pipeline is written to call new data that is not already stored in `pprs_raw.parquet`, and appends any new data. API calls are terminated once all data is collected, triggered by a final call containing less than a full batch (1000) records, and new data is released roughly once a month, on a 2 month delay for public use.

## Design Choices and Data Categorisation

Integer `DateKey`: PowerBI creates hidden hierarchy tables that can interfere with expected behaviour from cumulative value measures, creating a key for relationships avoids this issue where necessary.

Month Floored Dates: Reporting date isn't guaranteed to be consistent, so this makes sure there's always one row per month and makes data joins consistent for month on month graphing.

Star Schema: Splitting the data into `gold_calendar`, `gold_dim_field`, and `gold_data` parquet files keeps table size down, is supported fully in PowerBI and makes querying more efficient.

Operator as a degenerate dimension: Rather than an SCD type 2; whilst an operator of a field can change, the use of this as a dimension for the report created is minimal since it is concerned mainly with the field status itself and so operator is maintained in the data table per month per field.

Focus on production volumes: Rate columns can't be aggregated so volume is the metric  chosen for quantities outputted, and so `Total Gas` does not include gas condensate volumes, which are measured in cubic metres rather than kilo standard cubic metres, whilst associated gas IS included in total gas; associated gas is produced by oil wells, but it is measured in kilo standard cubic metres. The distinction is made between liquid and gaseous hydrocarbons at surface level and temperature.

Water Cut: Water cut doesn't work the same for gas fields, lacking the same need for reinjection and pressure stabilisation; there is a minimum requirement for oil production that would indicate a real water cut signal.

Basin names from region `FIELDAREA` codes: Creates user friendly report slicers

## Report Design

The visuals are titled individually with their measurements.

### Slicers

Selected Fuel: Filters the bubble graph and top 10 Field per fuel type visuals between Gas, Oil, and Condensate Gas.

PERIODDATE: Filters to show data between the selected dates, affecting all visuals

Area: Filters all visuals to show data only for fields in a region.

### Relationships

`gold_data` to `gold_calendar` DateKey many to one
`gold_data` to `gold_dim_field` FieldKey many to one

### Measures

The 3 parquet files are accompanied by a Manual Measures table, containing 3 folders with measures for the cards, the cumulative volumes, and for the field visuals.

## How to run

1. Install requirements from requirements.txt (`pip install -r requirements.txt`)
2. Run `UKCSpipeline.py`

DONE

Additionally, PowerBI doc can be updated with pipeline documents:

3. Open `UKCSProdCHANGEPATHS.pbix` and select transform data, then source for each parquet file
4. Copy each of `gold_calendar.parquet`, `gold_data.parquet`, and `gold_fields.parquet` into relative data source


## Source and Licensing

Data sourced from the NSTA (North Sea Transition Authority) Petroleum Production Reporting System, accessed through the NSTA ArcGIS FeatureServer API. The NSTA publishes this as open data governed under the NSTA user agreement for non-commercial use. This project is not associated, affiliated or endorsed by the NSTA or any third party.

>Contains information provided by the North Sea Transition Authority and/or other third parties.

Pipeline code released under MIT license.

## Further Samples

### Flaring

After the UN launched the Zero Routine Flaring by 2030 initiative in 2015, we can see an uptick in reported flaring % across all regions coinciding with the intiative.

![Flaring regions](Images/flaring.png)

### Piper Field

The Piper Alpha disaster which resulted in the deaths of 167 men sent a shockwave across the industry, and to communities all over, but particularly in the North East of Scotland where many of the men were from. The total loss of the platform itself is visible in the 5 year gap between the disaster and the commencement of production on Piper Bravo, where the switch to a gas production field is visible from 1993 onwards. The water cut % also dropped from its pre-disaster levels, which represents the repressurisation that occurred during the pause in field production.

![Piper Field Noteworthy Reduced Output](Images/piperfield.png)

### Water Cut and Field Maturation

![Water Cut % over time by region](Images/watercut.png)

Water cut % is one of the biggest signs of maturation. The Irish Sea has peaked at over 95%, where almost all of it's wells have now finished oil production following a ban on new exploration and extraction. North Sea water cuts are slowly rising, and with no new drilling licenses being awarded, the North Sea basin's water cut % will reach a similar level to the Irish Sea's before production is halted. Unless deeper fields are exploited this trend will continue, however the cost for such developments is higher, and so not necessarily economically viable.

### West of Shetland

On the other hand, the Shetland basin is relatively immature, with a low water cut %, and gas extraction peaking around 8 years ago.

![WoS is a relatively young field](Images/activeshetland.png)

