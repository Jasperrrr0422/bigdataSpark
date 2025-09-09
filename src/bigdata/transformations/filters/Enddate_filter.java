package bigdata.transformations.filters;

import java.time.LocalDate;

import bigdata.objects.StockPrice;
import org.apache.spark.api.java.function.FilterFunction;
/**
 * Filters stock price data based on a given dataset end date.
 * This function removes any stock price records that have a date beyond the specified threshold.
 */
public class Enddate_filter implements FilterFunction<StockPrice> {
    private String datasetEndDate;

    public Enddate_filter(String datasetEndDate) {
        this.datasetEndDate = datasetEndDate;
    }
    /**
     * Determines whether a given stock price entry should be included in the dataset.
     *
     * @param stockPrice The stock price object containing the date information.
     * @return `true` if the stock date is on or before the dataset end date, `false` otherwise.
     * @throws Exception If there is an error in date parsing.
     */
    @Override
    public boolean call(StockPrice stockPrice) throws Exception {

        LocalDate threshold = LocalDate.parse(datasetEndDate);

        LocalDate stockDate = LocalDate.of(stockPrice.getYear(), stockPrice.getMonth(), stockPrice.getDay());
        // Return true if the stock date is on or before the threshold, false otherwise
        return !stockDate.isAfter(threshold);
    }
}