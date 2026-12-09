package gomo.pig;

import java.io.IOException;

import org.apache.hadoop.mapreduce.Job;
import org.apache.pig.ResourceSchema;
import org.apache.pig.builtin.OrcStorage;
import org.apache.pig.impl.logicalLayer.FrontendException;

/** Use the declared input schema when a published hour contains no data files. */
public final class AnalyticsOrcStorage extends OrcStorage {
    private boolean hasOrcSchema;

    @Override
    public ResourceSchema getSchema(String location, Job job) throws IOException {
        ResourceSchema schema = super.getSchema(location, job);
        hasOrcSchema = schema != null;
        return schema;
    }

    @Override
    public RequiredFieldResponse pushProjection(RequiredFieldList fields) throws FrontendException {
        return hasOrcSchema ? super.pushProjection(fields) : new RequiredFieldResponse(false);
    }
}
