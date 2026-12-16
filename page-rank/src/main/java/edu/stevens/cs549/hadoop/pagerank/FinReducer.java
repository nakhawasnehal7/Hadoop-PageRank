package edu.stevens.cs549.hadoop.pagerank;

import java.io.IOException;
import java.net.URI;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class FinReducer extends Reducer<DoubleWritable, Text, Text, Text> {

	public void reduce(DoubleWritable key, Iterable<Text> values, Context context) throws IOException,
			InterruptedException {
		/* 
		 * TODO: For each value, emit: key:value, value:-rank
		 */
		Text rank = new Text(Double.toString(-key.get()));
		for (Text value : values) {
			context.write(value, rank);
		}
	}
}
