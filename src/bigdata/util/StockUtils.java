package bigdata.util;

import bigdata.objects.StockPrice;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class StockUtils {

    /**
     * Sorts a collection of stock prices in ascending order based on the date.
     *
     * @param iterable An iterable collection of StockPrice objects.
     * @return A sorted list of StockPrice objects, ordered from the earliest to the latest date.
     */
    public static List<StockPrice> sortStockPrices(Iterable<StockPrice> iterable) {
        List<StockPrice> sortedList = new ArrayList<>();

        // Convert the iterable to a list
        for (StockPrice stock : iterable) {
            sortedList.add(stock);
        }

        // Sort the list based on year, then month, then day
        sortedList.sort(new Comparator<StockPrice>() {
            @Override
            public int compare(StockPrice s1, StockPrice s2) {
                if (s1.getYear() != s2.getYear()) {
                    return Integer.compare(s1.getYear(), s2.getYear()); // Compare by year
                }
                if (s1.getMonth() != s2.getMonth()) {
                    return Integer.compare(s1.getMonth(), s2.getMonth()); // Compare by month
                }
                return Integer.compare(s1.getDay(), s2.getDay()); // Compare by day
            }
        });

        return sortedList;
    }
}