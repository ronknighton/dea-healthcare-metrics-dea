pip install -- 1. Nurse-to-patient ratio by hospital/state
CREATE TABLE marts.nurse_patient_ratio
WITH (external_location='s3://dea-healthcare-metrics/marts/nurse_patient_ratio/', format='PARQUET') AS
SELECT ccn, state, year_qtr,
  SUM(Hrs_RN + Hrs_LPN + Hrs_CNA) / NULLIF(SUM(MDScensus), 0) AS nurse_patient_ratio
FROM dea_healthcare_metrics.pbj_nurse_staffing
GROUP BY ccn, state, year_qtr;

-- 2. Total hours by hospital/state/month
CREATE TABLE marts.total_hours_by_month
WITH (external_location='s3://dea-healthcare-metrics/marts/total_hours_by_month/', format='PARQUET') AS
SELECT ccn, state, date_trunc('month', WorkDate) AS month,
  SUM(Hrs_RN+Hrs_LPN+Hrs_CNA+Hrs_RNDON+Hrs_RNadmin+Hrs_LPNadmin+Hrs_NAtrn+Hrs_MedAide) AS total_hours
FROM dea_healthcare_metrics.pbj_nurse_staffing
GROUP BY ccn, state, date_trunc('month', WorkDate);

-- 3. Occupancy rate trend (monthly)
CREATE TABLE marts.occupancy_trend
WITH (external_location='s3://dea-healthcare-metrics/marts/occupancy_trend/', format='PARQUET') AS
SELECT p.ccn, p.state, date_trunc('month', p.WorkDate) AS month,
  AVG(p.MDScensus / NULLIF(CAST(pi.certified_beds AS DOUBLE), 0)) AS occupancy_rate
FROM dea_healthcare_metrics.pbj_nurse_staffing p
JOIN dea_healthcare_metrics.provider_info pi ON p.ccn = pi.ccn
GROUP BY p.ccn, p.state, date_trunc('month', p.WorkDate);

-- 4. Bed utilization by hospital
CREATE TABLE marts.bed_utilization
WITH (external_location='s3://dea-healthcare-metrics/marts/bed_utilization/', format='PARQUET') AS
SELECT p.ccn,
  AVG(p.MDScensus / NULLIF(CAST(pi.certified_beds AS DOUBLE), 0)) AS bed_utilization
FROM dea_healthcare_metrics.pbj_nurse_staffing p
JOIN dea_healthcare_metrics.provider_info pi ON p.ccn = pi.ccn
GROUP BY p.ccn;

-- 5. Staffing vs. occupancy comparison (also serves metric 6, sorted at dashboard time)
CREATE TABLE marts.staffing_vs_occupancy
WITH (external_location='s3://dea-healthcare-metrics/marts/staffing_vs_occupancy/', format='PARQUET') AS
SELECT p.ccn, p.state, date_trunc('month', p.WorkDate) AS month,
  SUM(p.Hrs_RN+p.Hrs_LPN+p.Hrs_CNA)/NULLIF(SUM(p.MDScensus),0) AS nurse_patient_ratio,
  AVG(p.MDScensus / NULLIF(CAST(pi.certified_beds AS DOUBLE), 0)) AS occupancy_rate
FROM dea_healthcare_metrics.pbj_nurse_staffing p
JOIN dea_healthcare_metrics.provider_info pi ON p.ccn = pi.ccn
GROUP BY p.ccn, p.state, date_trunc('month', p.WorkDate);

-- 7. Staffing vs. readmission correlation
CREATE TABLE marts.staffing_vs_readmission
WITH (external_location='s3://dea-healthcare-metrics/marts/staffing_vs_readmission/', format='PARQUET') AS
SELECT p.ccn,
  SUM(p.Hrs_RN+p.Hrs_LPN+p.Hrs_CNA)/NULLIF(SUM(p.MDScensus),0) AS nurse_patient_ratio,
  s.score_numeric AS readmission_rate
FROM dea_healthcare_metrics.pbj_nurse_staffing p
JOIN dea_healthcare_metrics.snf_qrp s
  ON p.ccn = s.ccn AND s.measure_code = 'S_004_01_PPR_PD_RSRR'
GROUP BY p.ccn, s.score_numeric;

-- 8. Permanent vs. temp/contract staff ratio
CREATE TABLE marts.permanent_vs_contract
WITH (external_location='s3://dea-healthcare-metrics/marts/permanent_vs_contract/', format='PARQUET') AS
SELECT ccn, state,
  SUM(Hrs_RN_emp+Hrs_LPN_emp+Hrs_CNA_emp+Hrs_RNDON_emp+Hrs_RNadmin_emp+Hrs_LPNadmin_emp+Hrs_NAtrn_emp+Hrs_MedAide_emp) AS permanent_hours,
  SUM(Hrs_RN_ctr+Hrs_LPN_ctr+Hrs_CNA_ctr+Hrs_RNDON_ctr+Hrs_RNadmin_ctr+Hrs_LPNadmin_ctr+Hrs_NAtrn_ctr+Hrs_MedAide_ctr) AS contract_hours
FROM dea_healthcare_metrics.pbj_nurse_staffing
GROUP BY ccn, state;