package edu.stevens.cs549.hadoop.pagerank;

import java.io.IOException;

import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.io.*;

public class InitMapper extends Mapper<LongWritable, Text, Text, Text> {

	public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException,
			IllegalArgumentException {
		String line = value.toString(); // Converts Line to a String
		/* 
		 * TODO: Just echo the input, since it is already in adjacency list format.
		 * Alternatively, output adjacency pairs that will be collected by reducer.
		 */
		if (line.isEmpty()) {
			return;
		}
		String node;
		String adj;
		int colon = line.indexOf(':');
		if (colon >= 0) {
			node = line.substring(0, colon).trim();
			adj = line.substring(colon + 1).trim();
		} else {
			String[] parts = line.split("\\s+", 2);
			node = parts[0];
			adj = parts.length > 1 ? parts[1].trim() : "";
		}
		if (node.isEmpty()) {
			return;
		}
		context.write(new Text(node), new Text(adj));

	}

}
