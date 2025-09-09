package bigdata.app;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.List;
import java.util.stream.Collectors;

import bigdata.objects.*;

import bigdata.transformations.filters.*;
import bigdata.transformations.aggregation.StockTickerPairing;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;

import org.apache.spark.sql.*;

import bigdata.transformations.maps.PriceReaderMap;
import bigdata.transformations.pairing.AssetMetadataPairing;
import scala.Tuple2;

public class AssessedExercise {

	public static void main(String[] args) throws InterruptedException {

		//--------------------------------------------------------
		// Static Configuration
		//--------------------------------------------------------
		String datasetEndDate = "2020-04-01";
		double volatilityCeiling = 4;
		double peRatioThreshold = 25;

		long startTime = System.currentTimeMillis();

		// The code submitted for the assessed exerise may be run in either local or remote modes
		// Configuration of this will be performed based on an environment variable
		String sparkMasterDef = System.getenv("SPARK_MASTER");
		if (sparkMasterDef == null) {
			File hadoopDIR = new File("resources/hadoop/"); // represent the hadoop directory as a Java file so we can get an absolute path for it
			System.setProperty("hadoop.home.dir", hadoopDIR.getAbsolutePath()); // set the JVM system property so that Spark finds it
			sparkMasterDef = "local[4]"; // default is local mode with two executors
		}

		String sparkSessionName = "BigDataAE"; // give the session a name

		// Create the Spark Configuration 
		SparkConf conf = new SparkConf()
				.setMaster(sparkMasterDef)
				.setAppName(sparkSessionName);

		// Create the spark session
		SparkSession spark = SparkSession
				.builder()
				.config(conf)
				.getOrCreate();


		// Get the location of the asset pricing data
		String pricesFile = System.getenv("BIGDATA_PRICES");
		if (pricesFile == null) pricesFile = "resources/all_prices-noHead.csv"; // default is a sample with 3 queries

		// Get the asset metadata
		String assetsFile = System.getenv("BIGDATA_ASSETS");
		if (assetsFile == null) assetsFile = "resources/stock_data.json"; // default is a sample with 3 queries


		//----------------------------------------
		// Pre-provided code for loading the data
		//----------------------------------------

		// Create Datasets based on the input files

		// Load in the assets, this is a relatively small file
		Dataset<Row> assetRows = spark.read().option("multiLine", true).json(assetsFile);
		//assetRows.printSchema();
		System.err.println(assetRows.first().toString());
		JavaPairRDD<String, AssetMetadata> assetMetadata = assetRows.toJavaRDD().mapToPair(new AssetMetadataPairing());

		// Load in the prices, this is a large file (not so much in data size, but in number of records)
		Dataset<Row> priceRows = spark.read().csv(pricesFile); // read CSV file
		Dataset<Row> priceRowsNoNull = priceRows.filter(new NullPriceFilter()); // filter out rows with null prices
		Dataset<StockPrice> prices = priceRowsNoNull.map(new PriceReaderMap(), Encoders.bean(StockPrice.class)); // Convert to Stock Price Objects


		AssetRanking finalRanking = rankInvestments(spark, assetMetadata, prices, datasetEndDate, volatilityCeiling, peRatioThreshold);

		System.out.println(finalRanking.toString());

		System.out.println("Holding Spark UI open for 1 minute: http://localhost:4040");

		Thread.sleep(60000);

		// Close the spark session
		spark.close();

		String out = System.getenv("BIGDATA_RESULTS");
		String resultsDIR = "results/";
		if (out != null) resultsDIR = out;


		long endTime = System.currentTimeMillis();

		try {
			BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(new File(resultsDIR).getAbsolutePath() + "/SPARK.DONE")));

			Instant sinstant = Instant.ofEpochSecond(startTime / 1000);
			Date sdate = Date.from(sinstant);

			Instant einstant = Instant.ofEpochSecond(endTime / 1000);
			Date edate = Date.from(einstant);

			writer.write("StartTime:" + sdate.toGMTString() + '\n');
			writer.write("EndTime:" + edate.toGMTString() + '\n');
			writer.write("Seconds: " + ((endTime - startTime) / 1000) + '\n');
			writer.write('\n');
			writer.write(finalRanking.toString());
			writer.close();
		} catch (FileNotFoundException e) {
			e.printStackTrace();
		} catch (IOException e) {
			e.printStackTrace();
		}

	}


	public static AssetRanking rankInvestments(SparkSession spark, JavaPairRDD<String, AssetMetadata> assetMetadata, Dataset<StockPrice> prices, String datasetEndDate, double volatilityCeiling, double peRatioThreshold) {

		//----------------------------------------
		// Student's solution starts here
		//----------------------------------------
		// ------------------------------------------------------------------
		// Step 1: Filter the dataset to include only stock prices on or before the specified datasetEndDate.
		Dataset<StockPrice> filteredPrices = prices.filter(new Enddate_filter(datasetEndDate));

		// Step 2: Convert the filtered dataset into an RDD of key-value pairs (ticker, StockPrice)
		// and aggregate the values into lists. This avoids using groupByKey(), improving performance.
		// Each list is then sorted by date (from earliest to latest).
		JavaPairRDD<String, List<StockPrice>> sortedGroupedPrices = filteredPrices.toJavaRDD()
				.mapToPair(new StockTickerPairing())
				.aggregateByKey(
						new ArrayList<>(), // Zero value: an empty list of StockPrice objects
						(list, stock) -> { // Sequence operation: add each StockPrice to the list
							list.add(stock);
							return list;
						},
						(list1, list2) -> { // Combine operation: merge two lists and sort them by date
							list1.addAll(list2);
							list1.sort(Comparator.comparing(s -> LocalDate.of(s.getYear(), s.getMonth(), s.getDay())));
							return list1;
						}
				);

		// Step 3: Compute the 251-day volatility for each stock using the Stock251function,
		// then filter out stocks whose volatility exceeds the defined volatility ceiling.
		JavaPairRDD<String, Double> filteredVolatility = sortedGroupedPrices
				.mapValues(new Stock251function())
				.filter(new Volatility_4filter(volatilityCeiling));

		// Step 4: Join the volatility data with the asset metadata and filter out stocks whose
		// Price-to-Earnings (P/E) Ratio is not within the acceptable range (i.e., greater than or equal to peRatioThreshold or invalid).
		JavaPairRDD<String, Tuple2<Double, AssetMetadata>> filteredAssets = filteredVolatility
				.join(assetMetadata)
				.filter(new Filter25PERatio(peRatioThreshold)); // External function filtering out invalid P/E ratios

		// Step 5: Compute the 5-day Return on Investment (ROI) for each stock.
		JavaPairRDD<String, Double> stockROI = sortedGroupedPrices
				.mapValues(new StockROi5Days());

		// Step 6: Join the 5-day ROI data with the previously filtered asset metadata.
		JavaPairRDD<String, Tuple2<Double, Tuple2<Double, AssetMetadata>>> roiWithMetadata =
				stockROI.join(filteredAssets);

		// Step 7: Sort the resulting data by ROI in descending order and take the top 5 assets.
		// First, use the ROI as the key to sort, then extract the top 5 records.
		List<Tuple2<String, Tuple2<Double, Tuple2<Double, AssetMetadata>>>> top5 = roiWithMetadata
				.mapToPair(entry -> new Tuple2<>(entry._2._1, entry))  // Create a tuple with ROI as key and the original entry as value
				.sortByKey(false)  // Sort in descending order (highest ROI first)
				.take(5)  // Take the top 5 entries
				.stream()
				.map(Tuple2::_2)  // Remove the ROI key from the tuple
				.collect(Collectors.toList());

		// Step 8: Build the final AssetRanking object using the top 5 assets.
		// For each of the top assets, extract the ticker, ROI, volatility, and asset metadata,
		// and then create an Asset instance which is added to the final ranking array.
		AssetRanking finalRanking = new AssetRanking();
		Asset[] rankingArray = finalRanking.getAssetRanking();

		for (int i = 0; i < top5.size(); i++) {
			Tuple2<String, Tuple2<Double, Tuple2<Double, AssetMetadata>>> row = top5.get(i);

			String ticker = row._1;
			double roiVal = row._2._1;
			double volatility = row._2._2._1;
			AssetMetadata meta = row._2._2._2;

			AssetFeatures features = new AssetFeatures();
			features.setAssetReturn(roiVal);
			features.setAssetVolitility(volatility);
			features.setPeRatio(meta.getPriceEarningRatio());

			Asset asset = new Asset(
					ticker,
					features,
					meta.getName(),
					meta.getIndustry(),
					meta.getSector()
			);

			rankingArray[i] = asset;
		}

		finalRanking.setAssetRanking(rankingArray);
		return finalRanking;
	}
}