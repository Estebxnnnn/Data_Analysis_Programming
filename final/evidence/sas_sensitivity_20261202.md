# SAS sensitivity - 2026-12-02 04:37 UTC  (python -m tcmon.tools.sas_sensitivity)

Parameters: weights {'track': 0.25, 'wind': 0.25, 'heading': 0.25, 'doy': 0.25}, scales track 250.0 km, wind 15.0 kt, heading 45.0 deg, season 30.0 d, missing term 1.0.

## Current storm 2026319S08201 - XAVIER, South Pacific (33 candidates)

Baseline top 5: RON (1998) 41, ZAZU (2021) 28, SUSAN (1998) 28, MICK (1993) 28, EVAN (1997) 24

| Scenario | Top-5 overlap | Same #1 | #1 | SAS of #1 |
| --- | --- | --- | --- | --- |
| baseline | 5/5 | yes | RON (1998) | 41 |
| weight track x2 | 4/5 | yes | RON (1998) | 41 |
| weight wind x2 | 5/5 | yes | RON (1998) | 43 |
| weight heading x2 | 5/5 | yes | RON (1998) | 44 |
| weight doy x2 | 4/5 | yes | RON (1998) | 38 |
| without track | 5/5 | no | ZAZU (2021) | 43 |
| without wind | 3/5 | yes | RON (1998) | 39 |
| without heading | 3/5 | yes | RON (1998) | 37 |
| without doy | 3/5 | yes | RON (1998) | 48 |
| track scale x0.5 | 4/5 | yes | RON (1998) | 33 |
| track scale x2 | 5/5 | yes | RON (1998) | 46 |
| wind scale x0.5 | 4/5 | yes | RON (1998) | 35 |
| wind scale x2 | 4/5 | yes | RON (1998) | 45 |
| missing term 0.5 | 5/5 | yes | RON (1998) | 41 |
| missing term 2 | 5/5 | yes | RON (1998) | 41 |

## Current storm 2026321N11087 - AKVAN, North Indian Ocean (63 candidates)

Baseline top 5: JAWAD (2021) 62, UNNAMED (2016) 55, UNNAMED (1990) 54, HELEN (2013) 54, UNNAMED (1996) 52

| Scenario | Top-5 overlap | Same #1 | #1 | SAS of #1 |
| --- | --- | --- | --- | --- |
| baseline | 5/5 | yes | JAWAD (2021) | 62 |
| weight track x2 | 5/5 | yes | JAWAD (2021) | 62 |
| weight wind x2 | 5/5 | yes | JAWAD (2021) | 65 |
| weight heading x2 | 4/5 | yes | JAWAD (2021) | 58 |
| weight doy x2 | 4/5 | yes | JAWAD (2021) | 62 |
| without track | 3/5 | yes | JAWAD (2021) | 61 |
| without wind | 3/5 | no | UNNAMED (1998) | 63 |
| without heading | 5/5 | yes | JAWAD (2021) | 68 |
| without doy | 4/5 | yes | JAWAD (2021) | 61 |
| track scale x0.5 | 5/5 | yes | JAWAD (2021) | 55 |
| track scale x2 | 4/5 | yes | JAWAD (2021) | 65 |
| wind scale x0.5 | 5/5 | yes | JAWAD (2021) | 58 |
| wind scale x2 | 4/5 | yes | JAWAD (2021) | 63 |
| missing term 0.5 | 5/5 | yes | JAWAD (2021) | 62 |
| missing term 2 | 5/5 | yes | JAWAD (2021) | 62 |
