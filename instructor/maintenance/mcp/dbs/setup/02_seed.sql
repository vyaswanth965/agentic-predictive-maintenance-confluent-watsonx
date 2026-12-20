-- Seed data for the maintenance Postgres DB and the bundled SQLite snapshot
-- read by orchestrate/tools/history-bundle/maintenance_history_lookup.py.
-- Dates are relative to CURRENT_DATE / NOW() so "days ago" stays meaningful.

INSERT INTO machines (machine_id, machine_type, facility, criticality, technician_email) VALUES
    ('compressor-01', 'compressor', 'plant-north', 'high',     'm.torres@acme-plant.com'),
    ('compressor-02', 'compressor', 'plant-north', 'medium',   'm.torres@acme-plant.com'),
    ('pump-03',       'pump',       'plant-south', 'high',     'j.chen@acme-plant.com'),
    ('turbine-04',    'turbine',    'plant-south', 'critical', 'r.patel@acme-plant.com');

INSERT INTO maintenance_history (machine_id, event_date, event_type, description, technician) VALUES
    ('compressor-01', CURRENT_DATE - INTERVAL '180 days', 'corrective',
     'Bearing replacement - excessive vibration detected', 'M. Torres'),
    ('compressor-01', CURRENT_DATE - INTERVAL '30 days',  'preventive',
     'Routine inspection - all parameters within spec',    'M. Torres'),
    ('compressor-02', CURRENT_DATE - INTERVAL '90 days',  'corrective',
     'Motor assembly replacement - overheating reported',  'M. Torres'),
    ('compressor-02', CURRENT_DATE - INTERVAL '15 days',  'preventive',
     'Routine inspection - minor filter wear noted',       'M. Torres'),
    ('pump-03',       CURRENT_DATE - INTERVAL '60 days',  'corrective',
     'Seal replacement - pressure leak on discharge side', 'J. Chen'),
    ('pump-03',       CURRENT_DATE - INTERVAL '20 days',  'preventive',
     'Impeller cleaning - buildup reducing flow rate',     'J. Chen'),
    ('turbine-04',    CURRENT_DATE - INTERVAL '45 days',  'preventive',
     'Blade inspection - minor erosion on leading edges',  'R. Patel'),
    ('turbine-04',    CURRENT_DATE - INTERVAL '365 days', 'overhaul',
     'Full overhaul - bearings, seals, and blades replaced', 'R. Patel');

INSERT INTO parts_inventory (part_number, description, machine_type, quantity, status, lead_time_days) VALUES
    ('BK-4420',  'Bearing kit',      'compressor', 3,  'in_stock',    0),
    ('MA-7100',  'Motor assembly',   'compressor', 1,  'in_stock',    0),
    ('FS-2200',  'Filter set',       'compressor', 12, 'in_stock',    0),
    ('SK-3300',  'Seal kit',         'pump',       5,  'in_stock',    0),
    ('IMP-5500', 'Impeller',         'pump',       0,  'backordered', 14),
    ('GS-1100',  'Gasket set',       'pump',       8,  'in_stock',    0),
    ('BS-9900',  'Blade set',        'turbine',    1,  'in_stock',    0),
    ('BK-4420T', 'Bearing kit',      'turbine',    3,  'in_stock',    0),
    ('CL-6600',  'Coupling',         'turbine',    2,  'in_stock',    0);

-- incidents: operational events (alarm tripped, auto-shutdown, leak, etc.).
-- Distinct from maintenance_history (scheduled / corrective work).
--
-- Shape: for every (machine_type, sensor_type) pair there is a dominant
-- resolution pattern (60-100% of resolved incidents) that aligns with the
-- corresponding Option A of the maintenance manual. The minority incidents
-- reference a different option so the aggregate still shows a clear winner.
-- root_cause phrasing is standardized so dominant_fix_for can GROUP BY it.
--
-- Relative dates (NOW() - INTERVAL 'X days') keep the demo date-agnostic.
INSERT INTO incidents (machine_id, started_at, resolved_at, severity, description, root_cause) VALUES

    -- =====================================================================
    -- COMPRESSOR × VIBRATION  (4 incidents, 3 dominant Option A bearing fix)
    -- =====================================================================
    ('compressor-01',
     NOW() - INTERVAL '185 days',
     NOW() - INTERVAL '180 days',
     'CRITICAL',
     'Vibration alarm tripped - bearing-defect frequencies in spectrum',
     'Resolved by BK-4420 bearing replacement per §4.1.2 Option A'),
    ('compressor-01',
     NOW() - INTERVAL '160 days',
     NOW() - INTERVAL '159 days',
     'HIGH',
     'Rising vibration with BPFI component growing',
     'Resolved by BK-4420 bearing replacement per §4.1.2 Option A'),
    ('compressor-02',
     NOW() - INTERVAL '120 days',
     NOW() - INTERVAL '119 days',
     'HIGH',
     'Vibration spectrum shows bearing-defect frequency emerging on non-drive end',
     'Resolved by BK-4420 bearing replacement per §4.1.2 Option A'),
    ('compressor-01',
     NOW() - INTERVAL '75 days',
     NOW() - INTERVAL '75 days' + INTERVAL '3 hours',
     'MEDIUM',
     'Vibration rising with 1× RPM dominant after coupling work',
     'Resolved by laser shaft alignment per §4.1.1 Option A'),

    -- =====================================================================
    -- COMPRESSOR × TEMPERATURE  (3 incidents, 2 dominant Option A oil + filter)
    -- =====================================================================
    ('compressor-01',
     NOW() - INTERVAL '150 days',
     NOW() - INTERVAL '150 days' + INTERVAL '2 hours',
     'MEDIUM',
     'Bearing temperature drift with clean oil sample pending',
     'Resolved by oil change and FS-2200 filter replacement per §3.1.1 Option A'),
    ('compressor-02',
     NOW() - INTERVAL '100 days',
     NOW() - INTERVAL '100 days' + INTERVAL '90 minutes',
     'MEDIUM',
     'Bearing temperature drift over 48 h with clean oil sample pending',
     'Resolved by oil change and FS-2200 filter replacement per §3.1.1 Option A'),
    ('compressor-02',
     NOW() - INTERVAL '20 days',
     NOW() - INTERVAL '20 days' + INTERVAL '5 hours',
     'LOW',
     'Discharge temperature above curve at steady flow',
     'Resolved by BK-4420 bearing replacement per §3.1.1 Option B'),

    -- =====================================================================
    -- COMPRESSOR × PRESSURE  (3 incidents, 2 dominant Option A check valve)
    -- =====================================================================
    ('compressor-01',
     NOW() - INTERVAL '140 days',
     NOW() - INTERVAL '140 days' + INTERVAL '3 hours',
     'HIGH',
     'Discharge pressure low with rising temperature',
     'Resolved by discharge check valve rebuild per §5.1.1 Option A'),
    ('compressor-01',
     NOW() - INTERVAL '35 days',
     NOW() - INTERVAL '35 days' + INTERVAL '150 minutes',
     'MEDIUM',
     'Discharge pressure sagging under full load',
     'Resolved by discharge check valve rebuild per §5.1.1 Option A'),
    ('compressor-02',
     NOW() - INTERVAL '80 days',
     NOW() - INTERVAL '80 days' + INTERVAL '2 hours',
     'MEDIUM',
     'Discharge pressure feedback mismatch with commanded IGV position',
     'Resolved by IGV sensor recalibration per §5.1.1 Option B'),

    -- =====================================================================
    -- PUMP × VIBRATION  (4 incidents, 3 dominant Option A impeller cleaning)
    -- =====================================================================
    ('pump-03',
     NOW() - INTERVAL '130 days',
     NOW() - INTERVAL '128 days',
     'MEDIUM',
     'Vibration rising with flow trending down over 5 days',
     'Resolved by impeller cleaning per §4.2.1 Option A'),
    ('pump-03',
     NOW() - INTERVAL '85 days',
     NOW() - INTERVAL '83 days',
     'HIGH',
     'Vibration amplitude rising with no clear spectral feature',
     'Resolved by impeller cleaning per §4.2.1 Option A'),
    ('pump-03',
     NOW() - INTERVAL '40 days',
     NOW() - INTERVAL '38 days',
     'MEDIUM',
     'Gradual vibration increase correlated with flow drop',
     'Resolved by impeller cleaning per §4.2.1 Option A'),
    ('pump-03',
     NOW() - INTERVAL '10 days',
     NOW() - INTERVAL '10 days' + INTERVAL '4 hours',
     'LOW',
     'High-frequency broadband vibration rising with flow',
     'Resolved by operating-point adjustment to reduce cavitation per §4.2.2 Option A'),

    -- Unresolved (ongoing trend) — follows the dominant pattern
    ('pump-03',
     NOW() - INTERVAL '3 days',
     NULL,
     'MEDIUM',
     'Vibration amplitude trending upward over last 48 h',
     NULL),

    -- =====================================================================
    -- PUMP × PRESSURE  (3 incidents, 3 dominant Option A seal replacement)
    -- =====================================================================
    ('pump-03',
     NOW() - INTERVAL '175 days',
     NOW() - INTERVAL '171 days',
     'HIGH',
     'Discharge pressure falling slowly over shift with visible weeping',
     'Resolved by SK-3300 mechanical seal replacement per §5.2.2 Option A'),
    ('pump-03',
     NOW() - INTERVAL '115 days',
     NOW() - INTERVAL '111 days',
     'HIGH',
     'Seal area wet during walkdown, discharge pressure drifting',
     'Resolved by SK-3300 mechanical seal replacement per §5.2.2 Option A'),
    ('pump-03',
     NOW() - INTERVAL '64 days',
     NOW() - INTERVAL '60 days',
     'HIGH',
     'Pressure leak on discharge manifold',
     'Resolved by SK-3300 mechanical seal replacement per §5.2.2 Option A'),

    -- =====================================================================
    -- PUMP × TEMPERATURE  (3 incidents, 2 dominant Option A flush flow)
    -- =====================================================================
    ('pump-03',
     NOW() - INTERVAL '95 days',
     NOW() - INTERVAL '95 days' + INTERVAL '80 minutes',
     'MEDIUM',
     'Seal chamber temperature rising with flush flow indicator fluttering',
     'Resolved by seal flush flow restoration per §3.2.1 Option A'),
    ('pump-03',
     NOW() - INTERVAL '50 days',
     NOW() - INTERVAL '50 days' + INTERVAL '60 minutes',
     'MEDIUM',
     'Seal chamber temp rising; flush strainer partially blocked',
     'Resolved by seal flush flow restoration per §3.2.1 Option A'),
    ('pump-03',
     NOW() - INTERVAL '25 days',
     NOW() - INTERVAL '25 days' + INTERVAL '3 hours',
     'LOW',
     'Seal chamber temperature drift with visible weep',
     'Resolved by SK-3300 mechanical seal replacement per §3.2.1 Option B'),

    -- =====================================================================
    -- TURBINE × VIBRATION  (3 incidents, 2 dominant Option A thermal-rub warm-up)
    -- =====================================================================
    ('turbine-04',
     NOW() - INTERVAL '160 days',
     NOW() - INTERVAL '160 days' + INTERVAL '2 hours',
     'HIGH',
     'Synchronous vibration step after hot restart',
     'Resolved by extended warm-up procedure for thermal rub per §4.3.1 Option A'),
    ('turbine-04',
     NOW() - INTERVAL '95 days',
     NOW() - INTERVAL '95 days' + INTERVAL '90 minutes',
     'MEDIUM',
     'Synchronous vibration step after load change',
     'Resolved by extended warm-up procedure for thermal rub per §4.3.1 Option A'),
    ('turbine-04',
     NOW() - INTERVAL '45 days',
     NOW() - INTERVAL '44 days',
     'MEDIUM',
     'Irreversible vibration step; borescope revealed tip damage',
     'Resolved by BS-9900 blade replacement per §4.3.1 Option B'),

    -- =====================================================================
    -- TURBINE × TEMPERATURE  (3 incidents, 2 dominant Option A thermocouple)
    -- =====================================================================
    ('turbine-04',
     NOW() - INTERVAL '140 days',
     NOW() - INTERVAL '140 days' + INTERVAL '75 minutes',
     'HIGH',
     'Blade path temperature single-channel deviation',
     'Resolved by stage-2 thermocouple replacement per §3.3.1 Option A'),
    ('turbine-04',
     NOW() - INTERVAL '90 days',
     NOW() - INTERVAL '89 days',
     'HIGH',
     'Blade path temperature deviation between stages',
     'Resolved by stage-2 thermocouple replacement per §3.3.1 Option A'),
    ('turbine-04',
     NOW() - INTERVAL '30 days',
     NOW() - INTERVAL '30 days' + INTERVAL '4 hours',
     'LOW',
     'Blade path temperature drift correlated with feed-gas composition change',
     'Resolved by upstream supply correction per §3.3.1 Option B'),

    -- =====================================================================
    -- TURBINE × PRESSURE  (3 incidents, 3 dominant Option A upstream supply)
    -- =====================================================================
    ('turbine-04',
     NOW() - INTERVAL '170 days',
     NOW() - INTERVAL '170 days' + INTERVAL '4 hours',
     'MEDIUM',
     'Inlet pressure sagging out of band',
     'Resolved by upstream supply correction per §5.3.1 Option A'),
    ('turbine-04',
     NOW() - INTERVAL '75 days',
     NOW() - INTERVAL '75 days' + INTERVAL '3 hours',
     'HIGH',
     'Inlet pressure oscillating, positioner tracking fine',
     'Resolved by upstream supply correction per §5.3.1 Option A'),
    ('turbine-04',
     NOW() - INTERVAL '20 days',
     NOW() - INTERVAL '20 days' + INTERVAL '2 hours',
     'MEDIUM',
     'Inlet pressure below minimum for 15 minutes',
     'Resolved by upstream supply correction per §5.3.1 Option A');
