traffic = LOAD '$input' USING OrcStorage();
all_traffic = GROUP traffic ALL;
counts = FOREACH all_traffic GENERATE COUNT(traffic);
DUMP counts;
