package bigdata.transformations.filters;

import bigdata.objects.AssetMetadata;
import org.apache.spark.api.java.function.Function;
import scala.Tuple2;

import java.io.Serializable;

/**
 * Filters assets based on the Price-to-Earnings (P/E) Ratio.
 *
 */
public class Filter25PERatio implements Function<Tuple2<String, Tuple2<Double, AssetMetadata>>, Boolean>  {
    private static final long serialVersionUID = 1L;
    private final double peRatioThreshold;
    //@param: peRatioThreshold The maximum allowed P/E Ratio.
    public Filter25PERatio(double peRatioThreshold) {
        this.peRatioThreshold = peRatioThreshold;
    }
    //return P/E ratio < 25 and P/E != 0
    @Override
    public Boolean call(Tuple2<String, Tuple2<Double, AssetMetadata>> entry) throws Exception {
        AssetMetadata meta = entry._2._2;
        if (meta.getPriceEarningRatio() == 0.0) return false;
        return meta.getPriceEarningRatio() > 0 && meta.getPriceEarningRatio() < peRatioThreshold ;
    }
}