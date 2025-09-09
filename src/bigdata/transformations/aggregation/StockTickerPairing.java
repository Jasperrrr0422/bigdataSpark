package bigdata.transformations.aggregation;
import org.apache.spark.api.java.function.PairFunction;
import bigdata.objects.StockPrice;
import scala.Tuple2;

/**
 * A function to convert StockPrice into (StockTicker, StockPrice) pairs.
 */
public class StockTickerPairing implements PairFunction<StockPrice, String, StockPrice> {

    private static final long serialVersionUID = 1L;

    @Override
    public Tuple2<String, StockPrice> call(StockPrice stock) {
        return new Tuple2<String,StockPrice>(stock.getStockTicker(), stock);
    }
}