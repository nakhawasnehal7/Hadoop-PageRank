package edu.stevens.cs549.hadoop.pagerank;

import java.io.IOException;

import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.io.*;

public class IterMapper extends Mapper<LongWritable, Text, Text, Text> {
	static final String ADJ_MARKER = "ADJ:";

	public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException,
			IllegalArgumentException {
		String line = value.toString(); // Converts Line to a String
		String[] sections = line.split("\t"); // Splits it into two parts. Part 1: node;rank | Part 2: adj list

		if (sections.length > 2) // Checks if the data is in the incorrect format
		{
			throw new IOException("Incorrect data format");
		}
		if (sections.length != 2) {
			return;
		}
		
		/* 
		 * TODO: emit key: adj vertex, value: computed weight.
		 * 
		 * Remember to also emit the input adjacency list for this node!
		 * Put a marker on the string value to indicate it is an adjacency list.
		 */
		String[] nodeRank = sections[0].split(";");
		if (nodeRank.length != 2) {
			throw new IOException("Incorrect data format");
		}
		String node = nodeRank[0];
		double rank = Double.parseDouble(nodeRank[1]);

		String adjList = sections.length == 2 ? sections[1].trim() : "";
		if (adjList.isEmpty()) {
			// No out-links: nothing to distribute, but still pass the (empty) adjacency list
			// along so this node is kept in the next iteration.
			context.write(new Text(node), new Text(ADJ_MARKER));
			return;
		}
		String[] adj = adjList.split("\\s+");

		double weight = rank / adj.length;
		Text weightText = new Text(Double.toString(weight));
		for (String target : adj) {
			context.write(new Text(target), weightText);
		}

		// Pass the graph structure along to the next iteration.
		context.write(new Text(node), new Text(ADJ_MARKER + adjList));

	}

}
