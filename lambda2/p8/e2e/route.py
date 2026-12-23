"""M00 clone profile: G01 owns Raw only. No legacy forwarding or shared group."""
from .ingest import main

if __name__=="__main__":
    main(shared_trial=True)
