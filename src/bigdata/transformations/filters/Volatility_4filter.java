package bigdata.transformations.filters;

import org.apache.spark.api.java.function.Function;
import scala.Tuple2;

import java.io.Serializable;

/**
 * Filters out stocks with high volatility.
 */
public class Volatility_4filter implements Function<Tuple2<String, Double>, Boolean>{

    private static final long serialVersionUID = 1L;
    private final double volatilityCeiling; // Maximum allowable volatility

    /**
     * Constructor to set the volatility threshold.
     *
     * @param volatilityCeiling The maximum allowable volatility value.
     */
    public Volatility_4filter(double volatilityCeiling) {
        this.volatilityCeiling = volatilityCeiling;
    }

    /**
     * Determines if a stock's volatility is within the acceptable range.
     *
     * @param entry A Tuple2 where:
     *              - `_1` is the stock ticker (String).
     *              - `_2` is the computed volatility (Double).
     * @return `true` if the stock's volatility is below the threshold, `false` otherwise.
     */
    @Override
    public Boolean call(Tuple2<String, Double> entry) {
        return entry._2 < volatilityCeiling;
    }
}

