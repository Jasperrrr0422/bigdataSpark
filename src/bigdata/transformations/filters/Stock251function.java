package bigdata.transformations.filters;

import org.apache.spark.api.java.function.Function;
import bigdata.objects.StockPrice;
import bigdata.technicalindicators.Volitility;

import java.io.Serializable;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * Computes the 251-day stock volatility.
 * This function extracts the last 251 trading days from a given stock price list
 * and calculates the volatility based on the closing prices.
 */
public class Stock251function implements Function<List<StockPrice>, Double>{

    private static final long serialVersionUID = 1L;

    @Override
    // Avoids errors from empty or null data
    public Double call(List<StockPrice> sortedStocks) {
        if (sortedStocks == null || sortedStocks.isEmpty()) {
            return 0.0;
        }

        // **Sort the stock prices in ascending order (earliest to latest)**
        sortedStocks.sort((a, b) -> {
            LocalDate dateA = LocalDate.of(a.getYear(), a.getMonth(), a.getDay());
            LocalDate dateB = LocalDate.of(b.getYear(), b.getMonth(), b.getDay());
            return dateA.compareTo(dateB); // Ascending order
        });

        // Extract the last 251 records
        int size = sortedStocks.size();
        if (size > 251) {
            sortedStocks = sortedStocks.subList(size - 251, size);
        }

        // Extract closing prices
        List<Double> closePrices = new ArrayList<>();
        for (StockPrice stock : sortedStocks) {
            closePrices.add(stock.getClosePrice());
        }

        // **Calculate volatility
        return Volitility.calculate(closePrices);
    }
}