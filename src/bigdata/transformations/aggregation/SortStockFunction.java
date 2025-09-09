package bigdata.transformations.aggregation;

import org.apache.spark.api.java.function.Function;
import bigdata.objects.StockPrice;
import bigdata.util.StockUtils;
import java.util.List;


public class SortStockFunction implements Function<Iterable<StockPrice>, List<StockPrice>> {

    private static final long serialVersionUID = 1L;

    @Override
    public List<StockPrice> call(Iterable<StockPrice> iterable) {
        return StockUtils.sortStockPrices(iterable);
    }
}