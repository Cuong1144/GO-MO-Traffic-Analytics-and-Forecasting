"""Per-attempt admission. Preserve 18 GiB after up to two 4 GiB allocations."""
GIB=2**30

def budget(free,*,retry=False):
    if type(free) is not int or free<0:
        raise ValueError("Invalid free byte count")
    attempts=max(0,(free-18*GIB)//(4*GIB))
    needed=1 if retry else 2
    return dict(free_bytes=free,required_bytes=(18+4*needed)*GIB,ready=attempts>=needed,estimated_attempts=attempts)
