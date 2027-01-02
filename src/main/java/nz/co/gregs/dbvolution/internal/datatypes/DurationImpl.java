/*
 * Copyright 2015 gregorygraham.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nz.co.gregs.dbvolution.internal.datatypes;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.HashMap;
import nz.co.gregs.regexi.Regex;
import nz.co.gregs.regexi.RegexValueFinder;

/**
 *
 *
 * @author gregorygraham
 */
public class DurationImpl {

	private static final String ZERO_DURATION_STRING = "PT0H0M0.0S";
	private static final String HOURS_CAPTURE = "hours";
	private static final String MINUTES_CAPTURE = "minutes";
	private static final String SECONDS_CAPTURE = "seconds";
	private static final String INTERVAL_VALUES_1 = "intervalValues1";
	private static final String INTERVAL_VALUES_2 = "intervalValues2";
	private static final String INTERVAL_VALUES_3 = "intervalValues3";
	private static final String INTERVAL_VALUES_4 = "intervalValues4";
	private static final String INTERVAL_SPAN_FIRST = "intervalSpanStart";
	private static final String INTERVAL_SPAN_SECOND = "intervalSpanEnd";
  //  INTERVAL 0 1:0:0.0 DAY TO SECOND
  //  INTERVAL 1:0:0.0 HOUR TO SECOND ????
	private static final Regex INTERVAL_FORMAT_REGEX = Regex.empty()
          .literalCaseInsensitive("interval").once()
          .whitespace().oneOrMoreGreedy()
          .beginGroup() // every value is optional so group them and they're dividers
          .beginNamedCapture(INTERVAL_VALUES_1).anyCharacterIn("0123456789.").oneOrMoreGreedy().endNamedCapture()
          .anyCharacterIn(" :").once()
          .endGroup().onceOrNotAtAllGreedy() // they're optional so we want them once or never
          .beginGroup()
          .beginNamedCapture(INTERVAL_VALUES_2).anyCharacterIn("0123456789.").oneOrMoreGreedy().endNamedCapture()
          .anyCharacterIn(" :").once()
          .endGroup().onceOrNotAtAllGreedy()
          .beginGroup()
          .beginNamedCapture(INTERVAL_VALUES_3).anyCharacterIn("0123456789.").oneOrMoreGreedy().endNamedCapture()
          .anyCharacterIn(" :").once()
          .endGroup().onceOrNotAtAllGreedy()
          .beginGroup()
          .beginNamedCapture(INTERVAL_VALUES_4).anyCharacterIn("0123456789.").oneOrMoreGreedy().endNamedCapture()
          .endGroup().onceOrNotAtAllGreedy()
          .whitespace().zeroOrMoreGreedy()
          .beginNamedCapture(INTERVAL_SPAN_FIRST)
          .beginOrGroup() // the first span specification is required
          .literalCaseInsensitive("DAY")
          .or().literalCaseInsensitive("HOUR")
          .or().literalCaseInsensitive("MINUTE")
          .or().literalCaseInsensitive("SECOND") // ALL types can be in the first span field
          .endOrGroup().exactlyThisManyTimesGreedy(1)
          .endNamedCapture()
          .whitespace().zeroOrMoreGreedy()
          .literalCaseInsensitive("to").onceOrNotAtAllGreedy()
          .whitespace().zeroOrMoreGreedy()
          .beginNamedCapture(INTERVAL_SPAN_SECOND)
          .beginOrGroup()
          // the second span field can't DAY so start with HOUR
          .or().literalCaseInsensitive("HOUR")
          .or().literalCaseInsensitive("MINUTE")
          .or().literalCaseInsensitive("SECOND")
          .endOrGroup().onceOrNotAtAllGreedy()
          .endNamedCapture()
          .whitespace().zeroOrMoreGreedy()
          .toRegex();
	private static final Regex DURATION_FORMAT_REGEX = Regex.empty()
			.literal("PT").beginNamedCapture(HOURS_CAPTURE).numberLike().endNamedCapture()
			.literal("H").beginNamedCapture(MINUTES_CAPTURE).numberLike().endNamedCapture()
			.literal("M").beginNamedCapture(SECONDS_CAPTURE).numberLike().endNamedCapture()
			.literal("S").toRegex();
	private static final RegexValueFinder GET_HOURS = DURATION_FORMAT_REGEX.returnValueFrom(HOURS_CAPTURE);
	private static final RegexValueFinder GET_MINUTES = DURATION_FORMAT_REGEX.returnValueFrom(MINUTES_CAPTURE);
	private static final RegexValueFinder GET_SECONDS = DURATION_FORMAT_REGEX.returnValueFrom(SECONDS_CAPTURE);

  
	/**
	 * Default constructor
	 *
	 */
	public DurationImpl() {
	}

	/**
	 *
	 *
	 * @return the DateRepeat version of Zero
	 */
	public static String getZeroDurationString() {
		return ZERO_DURATION_STRING;
	}

	/**
	 *
	 * @param original the first date
	 * @param compareTo the second date
	 *
	 * @return the DateRepeat the represents the difference between these 2 dates
	 */
	public static String durationFromTwoDates(LocalDateTime original, LocalDateTime compareTo) {
		if (original == null || compareTo == null) {
			return null;
		}
    Duration between = Duration.between(original, compareTo);
    return between.toString();
  }
  
	/**
	 *
	 * @param interval the Duration to convert to DBDuration's string format
	 * @return the DBDuration equivalent of the Duration value
	 */
	public static String getDurationString(Duration interval) {
		if (interval == null) {
			return null;
		}
		int days = (int) interval.toDaysPart();
		int hours = interval.toHoursPart();
		int minutes = interval.toMinutesPart();

		int nanos = interval.toNanosPart();
		double seconds = interval.toSecondsPart() + (nanos / 1000000000.0);
		String intervalString = "P" + days + "DT" + hours + "H" + minutes + "M" + seconds + "S";
		return intervalString;
	}

	/**
	 *
	 * @param original the first date
	 * @param compareTo the second date
	 *
	 * @return TRUE if the DateRepeats are the same, otherwise FALSE
	 */
	public static boolean isEqualTo(String original, String compareTo) {
		return compareDurationStrings(original, compareTo) == 0;
	}

	/**
	 *
	 * @param original the first date
	 * @param compareTo the second date
	 *
	 * @return TRUE if the first DateRepeat value is greater than the second,
	 * otherwise FALSE
	 */
	public static boolean isGreaterThan(String original, String compareTo) {
		return compareDurationStrings(original, compareTo) == 1;
	}

	/**
	 *
	 * @param original the first date
	 * @param compareTo the second date
	 *
	 * @return TRUE if the first DateRepeat value is less than the second,
	 * otherwise FALSE
	 */
	public static boolean isLessThan(String original, String compareTo) {
		return compareDurationStrings(original, compareTo) == -1;
	}

	/**
	 *
	 * @param original the first date
	 * @param compareTo the second date
	 *
	 * @return -1 if the first DateRepeat is the smallest, 0 if they are equal,
	 * and 1 if the first is the largest.
	 */
	public static Integer compareDurationStrings(String original, String compareTo) {
    Duration orig = getDurationFromInterval(original);
    Duration comp = getDurationFromInterval(compareTo);
    return orig.compareTo(comp);
	}

	/**
	 *
	 * @param original the first date.
	 * @param intervalStr the DateRepeat to offset the date.
	 *
	 * @return the Date value offset by the DateRepeat value.
	 */
	public static LocalDateTime addDateAndDurationString(LocalDateTime original, String intervalStr) {
    Duration duration = getDurationFromInterval(intervalStr);

		LocalDateTime cal = LocalDateTime.from(original).plus(duration);
		return cal;
	}

	/**
	 *
	 * @param original the first date.
	 * @param intervalInput the DateRepeat to offset the date.
	 *
	 * @return the Date shift backwards (towards the past) by the DateRepeat
	 * value.
	 */
	public static LocalDateTime subtractDateAndDurationString(LocalDateTime original, String intervalInput) {
    Duration duration = getDurationFromInterval(intervalInput);

		LocalDateTime cal = LocalDateTime.from(original).minus(duration);
		return cal;
	}

	/**
	 *
	 * @param intervalStr the DateRepeat to parse
	 *
	 * @return the DateRepeat value represented by the String value
	 */
	public static Duration parseDurationFromGetString(String intervalStr) {
    return getDurationFromInterval(intervalStr);
	}

	/**
	 *
	 * @param intervalStr the DateRepeat
	 *
	 * @return get the fractional seconds to millisecond precision
	 * @throws NumberFormatException it's possible that the numbers are malformed 
	 */
	public static Integer getNanoPart(String intervalStr) throws NumberFormatException {
    Duration duration = getDurationFromInterval(intervalStr);
    return duration.toNanosPart();

	}

	/**
	 *
	 * @param intervalStr the DateRepeat
	 *
	 * @return get the integer and fractional seconds part of the DateRepeat
	 * @throws NumberFormatException it's possible that the numbers are malformed 
	 */
	public static Integer getSecondPart(String intervalStr) throws NumberFormatException {
    Duration duration = getDurationFromInterval(intervalStr);
    return duration.toSecondsPart();
	}

	/**
	 *
	 * @param intervalStr the DateRepeat
	 *
	 * @return get the minutes part of the DateRepeat
	 * @throws NumberFormatException it's possible that the numbers are malformed 
	 */
	public static Integer getMinutePart(String intervalStr) throws NumberFormatException {
    Duration duration = getDurationFromInterval(intervalStr);
    return duration.toMinutesPart();

	}

	/**
	 *
	 * @param input the DateRepeat
	 *
	 * @return get the hour part of the DateRepeat value
	 * @throws NumberFormatException it's possible that the numbers are malformed 
	 */
	public static Integer getHourPart(String input) throws NumberFormatException {
    Duration duration = getDurationFromInterval(input);
    return duration.toHoursPart();
	}
  public static Duration getDurationFromInterval(String intervalStr) {

    if (intervalStr == null || intervalStr.length() == 0) {
      return Duration.ZERO;
    }

    if(DURATION_FORMAT_REGEX.matchesEntireString(intervalStr)){
      return Duration.parse(intervalStr);
    }

    if(!INTERVAL_FORMAT_REGEX.matches(intervalStr)){
      return Duration.ZERO;
    }else{
      HashMap<String, String> captures = INTERVAL_FORMAT_REGEX.getAllNamedCapturesOfFirstMatchWithinString(intervalStr);
      var firstValue = captures.get(INTERVAL_VALUES_1);
      var secondValue = captures.get(INTERVAL_VALUES_2);
      var thirdValue = captures.get(INTERVAL_VALUES_3);
      var fourthValue = captures.get(INTERVAL_VALUES_4);
      var spanOne = captures.get(INTERVAL_SPAN_FIRST);
      var spanTwo = captures.get(INTERVAL_SPAN_SECOND);
      var days = 0l;
      var hours = 0l;
      var minutes = 0l;
      var seconds = 0.0d;
      
      if(spanTwo.isEmpty()){
        // dealing with a single value and time unit
        String value = firstValue;
        String span = spanOne;
        switch (span.toUpperCase()) {
          case "DAY":
            days = Long.parseLong(value);
            break;
          case "HOUR":
            hours = Long.parseLong(value);
            break;
          case "MINUTE":
            minutes = Long.parseLong(value);
            break;
          case "SECOND":
            seconds = Double.parseDouble(value);
            break;
          default:
            throw new AssertionError();
        }
      }else{
        // dealing with a 2 unit span
        switch (spanOne.toUpperCase()) {
          case "DAY":
            days = Long.parseLong(firstValue);
            hours = Long.parseLong(secondValue);
            if (!spanTwo.toUpperCase().equals("HOUR")) {
              minutes = Long.parseLong(thirdValue);
              if (spanTwo.toUpperCase().equals("SECOND")) {
                seconds = Double.parseDouble(fourthValue);
              }
            }
            break;
          case "HOUR":
            hours = Long.parseLong(firstValue);
            minutes = Long.parseLong(secondValue);
            if (spanTwo.toUpperCase().equals("SECOND")) {
              seconds = Double.parseDouble(thirdValue);
            }
            break;
          case "MINUTE":
            minutes = Long.parseLong(firstValue);
            seconds = Double.parseDouble(secondValue);
            break;
          default:
            throw new AssertionError();
        }
      }
    Duration duration = Duration.ZERO
            .plusDays(days)
            .plusHours(hours)
            .plusMinutes(minutes)
            .plusMillis(Math.round(seconds*1000));
    return duration;
    }
  }

}
