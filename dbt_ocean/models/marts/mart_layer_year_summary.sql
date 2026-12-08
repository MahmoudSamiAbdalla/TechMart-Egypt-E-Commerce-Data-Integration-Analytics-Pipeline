-- Average temperature and salinity per ocean depth layer and year
select
    l.LayerName,
    l.DepthLayerKey,
    t.Year,
    avg(f.TemperatureC) as AvgTempC,
    avg(f.SalinityPsu)  as AvgSalinity,
    count(*)            as Readings
from {{ source('ocean', 'FactOceanReadings') }} f
join {{ source('ocean', 'DimDepthLayer') }} l on l.DepthLayerKey = f.DepthLayerKey
join {{ source('ocean', 'DimTime') }} t on t.TimeKey = f.TimeKey
group by l.LayerName, l.DepthLayerKey, t.Year
