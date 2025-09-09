package bigdata.transformations.filters;

import org.apache.spark.api.java.function.Function;
import bigdata.objects.StockPrice;
import bigdata.technicalindicators.Returns;

import java.io.Serializable;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * Computes the 5-day Return on Investment (ROI) for a given list of stock prices.
 * This function sorts the stock prices by date, extracts the closing prices,
 * and calculates the ROI over the last 5 trading days.
 */
public class StockROi5Days implements Function<List<StockPrice>, Double> {

    private static final long serialVersionUID = 1L;

    /**
     * Computes the 5-day ROI for a stock based on its closing prices.
     *
     * @param sortedStocks A list of StockPrice objects containing historical stock data.
     * @return The computed 5-day ROI, or 0.0 if there are not enough data points.
     */
    @Override
    public Double call(List<StockPrice> sortedStocks) {
        // Ensure there are at least 5 trading days of data
        if (sortedStocks.size() < 5) return 0.0;

        // **Sort the stock prices in ascending order (earliest to latest)**
        sortedStocks.sort((a, b) -> {
            LocalDate dateA = LocalDate.of(a.getYear(), a.getMonth(), a.getDay());
            LocalDate dateB = LocalDate.of(b.getYear(), b.getMonth(), b.getDay());
            return dateA.compareTo(dateB); // Ascending order
        });

        // **Extract closing prices**
        List<Double> closePrices = new ArrayList<>();
        for (StockPrice sp : sortedStocks) {
            closePrices.add(sp.getClosePrice());
        }
        // **Compute the 5-day ROI**
        return Returns.calculate(5, closePrices);
    }
}