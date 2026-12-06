`providers.csv`, `services.csv` and `customers.csv` are copies of the synthetic Sahulat Data Pack
(clean/). The Lambda reads them from its own folder at cold start, so they must be in the same
zip as `lambda_function.py`.
